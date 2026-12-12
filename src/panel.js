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
const panelJoinRequestCooldownSecs = 10;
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
  personas: {},
  modelDraftId: '',
  modelCreate: false,
  modelDrafts: Object.create(null),
  knowledgeFilter: { scope: 'shared', group: '', q: '', status: '', offset: 0 },
  officialGroup: '',
  officialGroupsCursor: '',
  officialGroupsHistory: [],
  officialCandidateStatus: 'pending',
  officialCandidateOffset: 0,
  officialJoinCursor: '',
  officialJoinData: null,
  officialJoinLastReadAt: Object.create(null),
  officialJoinRetryAfterUntil: Object.create(null),
  officialJoinLoading: false,
  officialJoinGeneration: 0,
  officialJoinRefreshTimer: null,
  officialJoinUpdate: null
};
const pageNames = {
  overview: '概览', chats: '会话', persona: '人格', memory: '记忆',
  models: '模型', knowledge: '知识库', official: 'QQ群管理',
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
    state.modelDraftId = '';
    state.modelCreate = false;
    state.modelDrafts = Object.create(null);
    showLogin(error.message);
    return;
  }
  const message = error?.message || '请求失败';
  showToast(state.page === 'models' && !/[\u3400-\u9fff]/.test(message)
    ? '模型操作失败，请检查接口地址、网络连接和配置后重试。'
    : message);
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
function pageControls(offset, count, size, hasNext, onPage) {
  if (!offset && !hasNext) return null;
  const prev = button('上一页', () => onPage(Math.max(0, offset - size)), 'page-previous', 'chevron-right');
  prev.disabled = offset === 0;
  return h('nav', { class: 'row-actions list-pagination', 'aria-label': '列表分页' }, [
    prev,
    h('span', { class: 'sub', text: count ? `${offset + 1}–${offset + count}` : '空页' }),
    hasNext ? button('下一页', () => onPage(offset + size), '', 'chevron-right') : null
  ]);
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
function groupCapabilityFresh(capabilities, ttlSecs) {
  const checkedAt = Number(capabilities?.checked_at);
  const age = Math.floor(Date.now() / 1000) - checkedAt;
  return Number.isFinite(checkedAt) && age >= 0 && age < ttlSecs;
}
function officialJoinCooldownMs(group) {
  const expiresAt = (state.officialJoinLastReadAt[group] || 0) + panelJoinRequestCooldownSecs * 1000;
  const retryAfterUntil = state.officialJoinRetryAfterUntil[group] || 0;
  return Math.max(0, Math.max(expiresAt, retryAfterUntil) - Date.now());
}
function resetJoinRequestState() {
  clearTimeout(state.officialJoinRefreshTimer);
  state.officialJoinRefreshTimer = null;
  state.officialJoinCursor = '';
  state.officialJoinData = null;
  state.officialJoinLoading = false;
  state.officialJoinGeneration++;
  state.officialJoinUpdate = null;
}

/* 外壳 */
function setNavOpen(open) {
  const menu = $('#menu');
  const restoreFocus = document.body.classList.contains('nav-open') && $('#sidebar')?.contains(document.activeElement);
  document.body.classList.toggle('nav-open', open);
  const label = open ? '关闭导航' : '打开导航';
  menu?.setAttribute('aria-expanded', String(open));
  menu?.setAttribute('aria-label', label);
  menu?.setAttribute('title', label);
  $('#navBackdrop')?.classList.toggle('hidden', !open);
  if (open) $('#nav button.active')?.focus();
  else if (restoreFocus) menu?.focus();
}
function showLogin(message = '') {
  resetJoinRequestState();
  setNavOpen(false);
  $('#health').textContent = '未连接';
  $('#dot').className = 'dot';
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
  const toggleLabel = enabled ? '暂停' : '启动';
  toggleButton.setAttribute('aria-label', toggleLabel);
  toggleButton.replaceChildren(icon(enabled ? 'pause' : 'play'), h('span', { class: 'button-label', text: toggleLabel }));
  toggleButton.classList.toggle('primary', !enabled);
  $('#dry').classList.toggle('primary', !!dryRun);
  $('#lastSync').textContent = `更新于 ${new Date().toLocaleTimeString()}`;
  hydrateIcons(toggleButton);
}

/* 数据 */
async function api(path, { asBlob = false, ...options } = {}) {
  if (!state.token) throw new Error('请先输入管理令牌并连接');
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
    const error = new Error(body.error || `请求失败 ${response.status}`);
    error.status = response.status;
    throw error;
  }
  return !asBlob && response.headers.get('content-type')?.includes('json') ? response.json() : response.blob();
}
function decodePanelError(error) {
  const match = error?.message?.match(/HTTP (\d{3}), code (\d+)/i);
  if (!match) return error?.message || '';
  const code = Number(match[2]);
  const label = code === 11253 ? 'QQ API 白名单未开通'
    : code === 40062003 ? 'QQ API 权限不足'
      : code === 40103011 || code === 40103012 ? 'QQ API 权限尚未启用'
        : code === 100001 ? 'QQ API 请求达到限流上限' : 'QQ 平台错误';
  return `${label}（错误 ${code}）`;
}
function modelErrorLabel(errorClass) {
  const labels = {
    missing_secret: '未配置 API Key',
    unsafe_endpoint: '接口地址不安全',
    dns_rejected: '域名解析或安全检查失败',
    timeout: '连接超时',
    authentication: '密钥或权限错误',
    rate_limited: '请求过于频繁',
    provider_rejected: '上游服务拒绝请求',
    invalid_response: '上游返回内容无法识别',
    tool_incompatible: '上游不支持工具调用',
    network: '网络连接失败',
    configuration: '模型配置不可用'
  };
  return labels[errorClass] || '未知错误';
}
async function saveSettings(patch) {
  const current = await api('/settings');
  await api('/settings', { method: 'PUT', body: JSON.stringify({ ...current, ...patch }) });
  showToast('设置已保存');
  await refresh();
}
async function refresh({ quiet = false, preserveEditor = false } = {}) {
  if (!state.token) return;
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
let renderSeq = 0;
async function render() {
  const seq = ++renderSeq;
  const token = state.token;
  const content = $('#content');
  $('#title').textContent = pageNames[state.page] || pageNames.overview;
  const next = document.createDocumentFragment();
  try {
    await (views[state.page] || overview)(next);
  } catch (error) {
    if (seq === renderSeq && token === state.token) throw error;
    return;
  }
  if (seq !== renderSeq || token !== state.token) return;
  content.replaceChildren(next);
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
    const sessionFilter = encodeURIComponent(scope.value);
    const memories = await api(`/memories?session=${sessionFilter}&q=${encodeURIComponent(search.value)}&limit=200`);
    results.replaceChildren();
    if (!memories.length) results.append(empty('暂无匹配记忆'));
    memories.forEach(item => {
      const sourceId = `memory-sources-${item.id}`;
      const sources = h('div', { id: sourceId, class: 'memory-sources hidden' });
      let loadingSources = false;
      const sourceButton = button(`来源 ${item.source_count || 0}`, async () => {
        if (!sources.classList.contains('hidden')) {
          sources.classList.add('hidden');
          sources.replaceChildren();
          sourceButton.setAttribute('aria-expanded', 'false');
          return;
        }
        if (loadingSources) return;
        loadingSources = true;
        sourceButton.setAttribute('aria-busy', 'true');
        try {
          const rows = await api(`/memories/${item.id}/sources?session=${sessionFilter}`);
          sources.replaceChildren();
          if (!rows.length) sources.append(h('span', { class: 'sub', text: '暂无来源记录' }));
          rows.forEach(source => {
            sources.append(h('div', { class: 'memory-source' }, [
              h('div', { class: 'memory-meta sub mono', text: `${source.source_session} · ${source.role} · ${fmt(source.created_at)}` }),
              source.original_present
                ? h('p', { class: 'memory-source-preview', text: source.preview || '' })
                : h('p', { class: 'sub', text: '原消息已清理' }),
              source.stale ? tag('记忆内容已变化', 'yellow') : null
            ]));
          });
          sources.classList.remove('hidden');
          sourceButton.setAttribute('aria-expanded', 'true');
        } finally {
          loadingSources = false;
          sourceButton.removeAttribute('aria-busy');
        }
      });
      sourceButton.setAttribute('aria-expanded', 'false');
      sourceButton.setAttribute('aria-controls', sourceId);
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
    field('自动整理间隔（1–20 轮）', extractEvery),
    field('自动注入请求上限（0-20）', memoryRecall),
    h('div', { class: 'wide' }, [notice('circle-help', '设为 0 会关闭自动注入，模型仍可主动搜索记忆。每次自动注入最多 6 条。可在服务端 config.toml 的 [retrieval] 段启用语义检索，供自动召回和模型主动搜索使用。')]),
    h('div', { class: 'form-footer' }, [saveMemorySettings])
  ]);
  content.append(
    heading('长期记忆', '事实、人物档案、相处经验与说话方式'),
    section('自动整理与召回设置', memorySettings),
    section('来源与隐私', notice('circle-help', '来源只保存消息引用。打开来源时，原消息仍存在便可查看最多 300 个字符；原消息清理后只显示来源信息。清除会话会移除其来源引用，有其他来源的共享记忆仍可保留。')),
    section('添加记忆', addForm), section('检索与迁移', tools), section('记忆库', results)
  );
  await loadMemories();
}

function knowledgeScopeLabel(scope) {
  return scope?.kind === 'shared' ? '共享' : `群 ${scope?.group_openid || ''}`;
}
function parseKnowledgeScope(value) {
  return value === 'shared' ? { kind: 'shared' } : { kind: 'group', group_openid: value.slice(6) };
}
async function knowledge(content) {
  const filter = state.knowledgeFilter;
  const scope = select([['shared', '共享知识'], ['group:', '指定 QQ 群']], filter.scope);
  scope.setAttribute('aria-label', '知识作用域');
  const groupId = input(filter.group, { maxlength: 256, placeholder: '群 OpenID（群知识检索/录入时必填）', 'aria-label': '群 OpenID' });
  const search = input(filter.q, { maxlength: 256, placeholder: '搜索问题与答案', 'aria-label': '搜索知识库' });
  const status = select([['', '所有状态'], ['approved', '已启用'], ['disabled', '已停用']], filter.status);
  status.setAttribute('aria-label', '知识状态');
  const question = input('', { maxlength: 1000, placeholder: '用户可能提出的问题' });
  const answer = h('textarea', { maxlength: 4000, placeholder: '已确认的答案' });
  const file = input('', { type: 'file', accept: 'application/json,.json' });
  const results = h('div', { class: 'memory-list' });
  const pageSize = 50;
  let loadSeq = 0;
  const scopeValue = () => scope.value === 'shared' ? 'shared' : `group:${groupId.value.trim()}`;
  function requireScope() {
    const value = scopeValue();
    if (value === 'group:') throw new Error('群知识需要填写群 OpenID');
    return value;
  }
  async function loadKnowledge(offset = filter.offset) {
    const seq = ++loadSeq;
    Object.assign(filter, { scope: scope.value, group: groupId.value, q: search.value, status: status.value, offset });
    const value = scopeValue();
    if (value === 'group:') {
      results.replaceChildren(empty('请输入群 OpenID 后搜索'));
      return;
    }
    const params = new URLSearchParams({ scope: value, q: filter.q, limit: String(pageSize + 1), offset: String(offset) });
    if (filter.status) params.set('status', filter.status);
    const page = await api(`/knowledge?${params}`);
    if (seq !== loadSeq) return;
    const entries = page.slice(0, pageSize);
    const hasNext = page.length > pageSize;
    results.replaceChildren();
    if (!entries.length) results.append(empty(offset ? '当前页没有匹配知识' : '暂无匹配知识'));
    entries.forEach(entry => {
      const copy = h('div', {}, [
        h('strong', { text: `${knowledgeScopeLabel(entry.scope)} · ${entry.status === 'approved' ? '已批准' : '已停用'}` }),
        h('p', { text: `问：${entry.question}` }), h('p', { text: `答：${entry.answer}` }),
      h('div', { class: 'memory-meta sub', text: `更新于 ${fmt(entry.updated_at)}${entry.source_candidate_id ? ` · 来源候选 ${entry.source_candidate_id}` : ''}${entry.source_message_count ? ` · ${entry.source_message_count} 条来源消息` : ''}` })
      ]);
      const actions = h('div', { class: 'row-actions' });
      actions.append(button('编辑', async () => {
        const editQuestion = input(entry.question, { maxlength: 1000 });
        const editAnswer = h('textarea', { maxlength: 4000 });
        editAnswer.value = entry.answer;
        const editor = h('div', { class: 'form' }, [field('问题', editQuestion), field('答案', editAnswer, 'wide')]);
        copy.replaceChildren(editor);
        actions.replaceChildren(button('保存修改', async () => {
          await api(`/knowledge/${entry.id}`, { method: 'PUT', body: JSON.stringify({ question: editQuestion.value, answer: editAnswer.value }) });
          await loadKnowledge();
        }, 'primary'), button('取消', () => loadKnowledge()));
      }), button(entry.status === 'approved' ? '停用' : '启用', async () => {
        await api(`/knowledge/${entry.id}`, { method: 'PUT', body: JSON.stringify({ status: entry.status === 'approved' ? 'disabled' : 'approved' }) });
        await loadKnowledge();
      }), button('删除', async () => {
        if (!confirm('永久删除该知识条目？')) return;
        await api(`/knowledge/${entry.id}`, { method: 'DELETE' });
        await loadKnowledge();
      }, 'danger'));
      if (entry.scope?.kind === 'group') actions.append(button('设为共享', async () => {
        if (!confirm('所有群和私聊都能检索已启用的共享知识。如果来源于群学习，原有的来源关系仍会保留。确认设为共享？')) return;
        await api(`/knowledge/${entry.id}/scope`, { method: 'POST', body: JSON.stringify({ scope: { kind: 'shared' }, confirm_shared: true }) });
        showToast('范围已设为共享，可切换到共享知识查看');
      await loadKnowledge(0);
      }));
      results.append(h('article', { class: 'memory' }, [copy, actions]));
    });
    const pagination = pageControls(offset, entries.length, pageSize, hasNext, loadKnowledge);
    if (pagination) results.append(pagination);
  }
  const add = button('添加知识', async () => {
    const value = requireScope();
    if (!question.value.trim() || !answer.value.trim()) throw new Error('问题和答案不能为空');
    await api('/knowledge', { method: 'POST', body: JSON.stringify({ question: question.value, answer: answer.value, scope: parseKnowledgeScope(value) }) });
    question.value = ''; answer.value = '';
    await loadKnowledge(0);
    showToast('知识已添加');
  }, 'primary');
  const importButton = button('导入 JSON', async () => {
    if (!file.files?.[0]) throw new Error('先选择知识库 JSON 文件');
    if (file.files[0].size > 10 * 1024 * 1024) throw new Error('文件不能超过 10 MiB');
    const raw = JSON.parse(await file.files[0].text());
    const entries = Array.isArray(raw) ? raw : raw?.entries;
    if (!Array.isArray(entries)) throw new Error('JSON 须为数组或包含 entries 数组');
    if (!confirm(`将按文件中的范围导入 ${entries.length} 条知识。带有 shared 范围的已启用条目可被所有群和私聊检索。继续？`)) return;
    const result = await api('/knowledge/import', { method: 'POST', body: JSON.stringify({ version: raw.version ?? 1, entries }) });
    await loadKnowledge(0);
    showToast(`已导入 ${result.imported ?? entries.length} 条知识`);
  });
  const exportButton = button('导出 JSON', async () => {
    const blob = await api(`/knowledge/export?scope=${encodeURIComponent(requireScope())}`, { asBlob: true });
    const url = URL.createObjectURL(blob);
    h('a', { href: url, download: 'dfybot-knowledge.json' }).click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  });
  const resetAndLoad = guarded(() => loadKnowledge(0));
  scope.addEventListener('change', resetAndLoad);
  status.addEventListener('change', resetAndLoad);
  groupId.addEventListener('change', resetAndLoad);
  groupId.addEventListener('keydown', event => { if (event.key === 'Enter') resetAndLoad(event); });
  search.addEventListener('keydown', event => { if (event.key === 'Enter') resetAndLoad(event); });
  content.append(
    heading('知识库与 RAG', '知识与个人长期记忆分开管理；只有已批准内容会提供给模型检索'),
    section('检索范围', h('div', { class: 'row-actions memory-tools' }, [scope, groupId, search, status, button('搜索', resetAndLoad), exportButton, file, importButton])),
    section('新增知识', h('div', { class: 'form' }, [field('问题', question), field('答案', answer, 'wide'), h('div', { class: 'form-footer' }, [add])])),
    section('知识条目', results),
    section('数据范围', notice('shield-check', '学习知识批准后默认留在来源群。设为共享后，所有群和私聊均可检索已启用的条目；成员学习数据清理仍能删除由该成员参与形成的知识。'))
  );
  await loadKnowledge();
}

async function models(content) {
  const data = await api('/models');
  const profiles = data.profiles || [];
  const active = profiles.find(profile => profile.id === data.active_profile_id);
  const selected = state.modelCreate ? undefined : (profiles.find(profile => profile.id === state.modelDraftId) || profiles.find(profile => profile.id === data.active_profile_id) || profiles[0]);
  const presets = data.presets || [];
  const openaiPreset = presets.find(preset => preset.id === 'openai') || presets[0];
  const draftKey = selected?.id || '__new__';
  const draft = state.modelDrafts[draftKey] || {};
  const draftValue = (key, fallback) => draft[key] !== undefined ? draft[key] : fallback;
  const id = input(selected?.id || '', { readOnly: true, placeholder: '保存后由服务端生成' });
  const label = input(draftValue('label', selected?.label || ''), { maxlength: 100, placeholder: '例如：主模型' });
  const provider = select([...(presets || []).map(preset => [preset.id, preset.label]), ['custom', '自定义兼容服务']], draftValue('provider', selected ? (selected.provider || 'custom') : (openaiPreset?.id || 'custom')));
  const selectedPreset = selected && presets.find(preset => preset.id === selected.provider);
  const baseUrl = input(draftValue('baseUrl', selected ? '' : (openaiPreset?.base_url || '')), { type: 'url', maxlength: 2048, placeholder: selected ? '当前接口地址已保存且不会回显；留空保持原地址' : '例如：https://api.example.com/v1；也可填写到 /v1/models' });
  let baseUrlChanged = draftValue('baseUrlChanged', !selected);
  const modelId = input(draftValue('modelId', selected?.model_id || ''), { maxlength: 200, placeholder: '选择上游模型，或手动填写模型 ID' });
  const timeout = input(draftValue('timeout', selected?.timeout_secs || 30), { type: 'number', min: 5, max: 180 });
  const maxTokens = input(draftValue('maxTokens', selected?.max_tokens || 2048), { type: 'number', min: 1, max: 8192 });
  const temperature = input(draftValue('temperature', selected?.temperature ?? 0.7), { type: 'number', min: 0, max: 2, step: 0.1 });
  const passwordType = ['pass', 'word'].join('');
  const key = input(draftValue('apiKey', ''), { type: passwordType, autocomplete: `new-${passwordType}`, placeholder: selected?.key_configured ? '已配置；留空保持原密钥' : '只在此处写入，不会回显' });
  let fetchedModelIds = draftValue('modelChoices', []);
  const modelChoices = select([
    ['', fetchedModelIds.length ? '选择上游模型…' : '先获取上游模型列表'],
    ...fetchedModelIds.map(modelId => [modelId, modelId])
  ], draftValue('selectedModel', ''));
  modelChoices.disabled = !fetchedModelIds.length;
  let fetchModelsButton;
  let catalogRestoreRevision = 0;
  let catalogRestoreTimer;
  let catalogIsCached = fetchedModelIds.length > 0;
  const clearModelChoices = () => {
    fetchedModelIds = [];
    catalogIsCached = false;
    modelChoices.replaceChildren(h('option', { value: '', text: '先获取上游模型列表' }));
    modelChoices.disabled = true;
    if (fetchModelsButton) fetchModelsButton.textContent = '获取模型列表';
  };
  const tools = toggle('声明支持工具调用', draftValue('tools', !!selected?.capabilities?.tools));
  const vision = toggle('支持视觉输入', draftValue('vision', !!selected?.capabilities?.vision));
  const profileSelect = select([['', '选择模型配置…'], ...profiles.map(profile => [profile.id, `${profile.label}${profile.id === data.active_profile_id ? ' · 当前使用' : ''}`])], selected?.id || '');
  const saveModelDraft = () => {
    state.modelDrafts[draftKey] = {
      provider: provider.value,
      label: label.value,
      baseUrl: baseUrl.value,
      baseUrlChanged,
      modelId: modelId.value,
      timeout: timeout.value,
      maxTokens: maxTokens.value,
      temperature: temperature.value,
      apiKey: key.value,
      tools: tools[1].checked,
      vision: vision[1].checked,
      modelChoices: [...modelChoices.options].slice(1).map(option => option.value),
      selectedModel: modelChoices.value,
    };
  };
  const setModelCatalog = (ids, cached) => {
    fetchedModelIds = Array.isArray(ids) ? ids : [];
    catalogIsCached = cached && fetchedModelIds.length > 0;
    modelChoices.replaceChildren(
      h('option', { value: '', text: fetchedModelIds.length ? '选择上游模型…' : '未找到可用模型' }),
      ...fetchedModelIds.map(id => h('option', { value: id, text: id }))
    );
    modelChoices.disabled = !fetchedModelIds.length;
    modelChoices.value = fetchedModelIds.includes(modelId.value.trim()) ? modelId.value.trim() : '';
    if (fetchModelsButton) fetchModelsButton.textContent = catalogIsCached ? '刷新模型列表' : '获取模型列表';
    saveModelDraft();
  };
  const restoreModelCatalog = async () => {
    const revision = ++catalogRestoreRevision;
    const params = new URLSearchParams();
    if (selected && !baseUrlChanged) params.set('profile_id', selected.id);
    if (baseUrl.value.trim() && (!selected || baseUrlChanged)) params.set('base_url', baseUrl.value.trim());
    if (!params.toString()) return;
    try {
      const result = await api(`/models/catalog?${params.toString()}`);
      if (revision !== catalogRestoreRevision || !result.cached) return;
      setModelCatalog(result.models || [], true);
    } catch (_) {
      // A missing cache or temporary panel error should not block model editing.
    }
  };
  const scheduleModelCatalogRestore = () => {
    catalogRestoreRevision += 1;
    clearTimeout(catalogRestoreTimer);
    catalogRestoreTimer = setTimeout(() => { restoreModelCatalog(); }, 300);
  };
  modelChoices.addEventListener('change', () => {
    if (modelChoices.value) modelId.value = modelChoices.value;
    saveModelDraft();
  });
  modelId.addEventListener('input', () => { modelChoices.value = ''; saveModelDraft(); });
  [label, timeout, maxTokens, temperature].forEach(control => control.addEventListener('input', saveModelDraft));
  [tools[1], vision[1]].forEach(control => control.addEventListener('change', saveModelDraft));
  fetchModelsButton = button('获取模型列表', async () => {
    const apiKey = key.value;
    const endpoint = baseUrl.value.trim();
    if ((!selected || baseUrlChanged) && !endpoint) throw new Error('请先填写模型接口基础地址');
    if ((!selected || baseUrlChanged) && !apiKey.trim()) throw new Error('请填写可用于此接口的 API Key');
    saveModelDraft();
    fetchModelsButton.disabled = true;
    try {
      const request = {};
      if (selected) request.profile_id = selected.id;
      if (!selected || baseUrlChanged) request.base_url = endpoint;
      if (apiKey) request.api_key = apiKey;
      const result = await api('/models/catalog', { method: 'POST', body: JSON.stringify(request) });
      const ids = result.models || [];
      setModelCatalog(ids, true);
      showToast(`已获取并保存 ${ids.length} 个模型${result.truncated ? '（列表较长，已保存前 500 个）' : ''}`);
    } finally {
      fetchModelsButton.disabled = false;
      saveModelDraft();
    }
  });
  key.addEventListener('input', saveModelDraft);
  const modelIdPicker = h('div', { class: 'model-id-picker' }, [modelId, modelChoices, fetchModelsButton]);
  const endpointWarning = h('div', { class: 'field wide' }, [notice('circle-help', '更换端点后，留空 API Key 会继续使用现有密钥，并发送给新端点。若服务商不同，请确认此密钥可用于新服务商，或同时填写新密钥。')]);
  endpointWarning.classList.toggle('hidden', !selected);
  const setBaseUrlChanged = changed => {
    baseUrlChanged = changed;
    endpointWarning.classList.toggle('hidden', !selected || !changed);
  };
  profileSelect.disabled = !profiles.length;
  profileSelect.addEventListener('change', () => { state.modelCreate = false; state.modelDraftId = profileSelect.value; render().catch(reportError); });
  provider.addEventListener('change', () => {
    clearModelChoices();
    if (provider.value === 'custom') {
      baseUrl.value = '';
    } else {
      baseUrl.value = presets.find(preset => preset.id === provider.value)?.base_url || '';
    }
    setBaseUrlChanged(!selected || provider.value !== selected.provider);
    saveModelDraft();
    scheduleModelCatalogRestore();
  });
  baseUrl.addEventListener('input', () => {
    clearModelChoices();
    setBaseUrlChanged(!selected || baseUrl.value.trim() !== (selectedPreset?.base_url || ''));
    saveModelDraft();
    scheduleModelCatalogRestore();
  });
  restoreModelCatalog();
  const saveModelProfile = async () => {
    if ((!selected || baseUrlChanged) && !baseUrl.value.trim()) throw new Error('请填写完整的模型接口基础地址；服务端不会回传自定义接口路径');
    const path = selected ? `/models/${encodeURIComponent(selected.id)}` : '/models';
    const body = { label: label.value.trim(), protocol: 'openai_chat_completions', model_id: modelId.value.trim(), timeout_secs: Number(timeout.value), max_tokens: Number(maxTokens.value), temperature: Number(temperature.value), capabilities: { tools: tools[1].checked, vision: vision[1].checked }, api_key: key.value };
    if (baseUrlChanged) body.base_url = baseUrl.value.trim();
    const saved = await api(path, { method: selected ? 'PUT' : 'POST', body: JSON.stringify(body) });
    showToast('模型配置已保存'); delete state.modelDrafts[draftKey]; state.modelDraftId = saved.id || selected?.id || ''; state.modelCreate = false; await render();
  };
  const deleteModelProfile = async profile => {
    const isActive = profile.id === data.active_profile_id;
    const warning = isActive ? '此配置正在使用。删除后机器人将暂时没有可用模型，直到你激活其他配置。' : '此操作不可撤销。';
    if (!confirm(`确定删除模型配置“${profile.label}”吗？${warning}`)) return;
    await api(`/models/${encodeURIComponent(profile.id)}`, { method: 'DELETE' });
    delete state.modelDrafts[profile.id];
    if (state.modelDraftId === profile.id) state.modelDraftId = '';
    state.modelCreate = false;
    showToast(isActive ? '模型配置已删除；请激活其他配置以恢复机器人回复' : '模型配置已删除');
    await render();
  };
  const form = h('div', { class: 'form' }, [
    field('已有配置', profileSelect), field('内部 ID', id), field('显示名称', label), field('兼容接口基础地址（HTTPS；编辑时留空保持原地址）', baseUrl, 'wide'),
    field('API Key（写入后不可读取）', key, 'wide'), selected ? endpointWarning : null,
    field('模型 ID（可从上游选择，也可手动填写）', modelIdPicker, 'wide'), field('超时（秒）', timeout), field('最大输出令牌数', maxTokens), field('温度参数', temperature),
    tools[0],
    field('工具调用验证', tag(selected?.capabilities?.tools_verified ? '已验证' : (selected?.capabilities?.tools ? '需连接测试' : '不适用'), selected?.capabilities?.tools_verified ? 'green' : 'yellow')),
    vision[0],
    h('div', { class: 'form-footer wide' }, [button('保存模型', saveModelProfile, 'primary'), !state.modelCreate ? button('新增配置', () => { state.modelDraftId = ''; state.modelCreate = true; return render(); }) : (profiles.length ? button('取消新增', () => { delete state.modelDrafts.__new__; state.modelDraftId = ''; state.modelCreate = false; return render(); }) : null), selected ? button('激活', async () => {
      await api('/models/active', { method: 'PUT', body: JSON.stringify({ profile_id: selected.id }) }); showToast('已切换活动模型'); await render();
    }) : null, selected ? button('测试连接', async () => {
      const result = await api('/models/test', { method: 'POST', body: JSON.stringify({ profile_id: selected.id }) });
      if (result.ok) {
        showToast(`连接成功 · ${result.latency_ms} ms · ${result.model}${selected.capabilities?.tools ? (result.tools_verified ? ' · 工具调用已验证' : ' · 工具调用未验证') : ''}`);
      } else {
        showToast(`连接失败 · ${modelErrorLabel(result.error_class)} · ${result.model || selected.model_id}`);
      }
      await render();
    }) : null, selected ? button('删除配置', () => deleteModelProfile(selected), 'danger') : null])
  ]);
  const rows = profiles.map(profile => {
    const activeStatus = data.active_runtime_ready ? '活动中' : '活动配置不可用';
    const actions = h('td', { class: 'row-actions' }, [
      button('编辑', () => { state.modelDraftId = profile.id; state.modelCreate = false; return render(); }),
      button('删除', () => deleteModelProfile(profile), 'danger')
    ]);
    return h('tr', {}, [
      td(profile.label), td(profile.model_id), td(profile.endpoint_host || '未返回端点主机'),
      td(profile.key_configured ? '已配置' : '未就绪'),
      td(profile.capabilities?.tools ? (profile.capabilities.tools_verified ? '已验证' : '未验证') : '不支持'),
      td(profile.id === data.active_profile_id ? activeStatus : '待用'), actions
    ]);
  });
  content.append(
    heading('模型配置', '支持兼容 OpenAI 聊天补全接口的服务；每次请求使用当前活动模型'),
    section('当前模型', notice(data.active_runtime_ready ? 'check' : 'circle-help', active ? (data.active_runtime_ready ? `${active.label} · ${active.model_id} 已载入。可使用连接测试确认服务是否响应。` : `${active.label} 尚未载入，检查端点、密钥后重新激活。`) : '尚无活动模型。保存配置后测试连接，再激活要使用的模型。')),
    section('配置模型', [field('厂商预设', provider), form,
      notice('circle-help', '获取模型列表会请求上游的 GET /v1/models。接口基础地址可填写到 /v1，也可直接填写完整的 /v1/models 地址。'),
      notice('shield-check', '模型接口仅支持公网 HTTPS。通过面板填写的 API Key 由服务端单独保存，数据库只保留密钥引用。'),
      notice('circle-help', '聊天上下文、相关记忆、检索到的知识和群学习问答会发送给当前模型服务商。请确认服务商可信并了解其数据处理政策。')]),
    section('已保存配置', rows.length ? table(['名称', '模型', '主机', '密钥', '工具调用', '状态', '操作'], rows) : empty('尚无模型配置'))
  );
}

async function official(content) {
  const seq = renderSeq;
  const token = state.token;
  const groupsQuery = new URLSearchParams({ limit: '100' });
  if (state.officialGroupsCursor) groupsQuery.set('cursor', state.officialGroupsCursor);
  const data = await api(`/qq/groups?${groupsQuery}`);
  if (seq !== renderSeq || token !== state.token) return;
  const connectionState = data.official_connection || state.data.official_connection?.state || 'unknown';
  const connectionLabels = {
    disabled: '未启用', connecting: '正在连接 Gateway', connected: 'Gateway 已连接',
    disconnected: 'Gateway 已断开', webhook_observed: 'Webhook 已收到事件', unknown: '状态未知'
  };
  const connectionLabel = connectionLabels[connectionState] || '状态未知';
  const groups = data.groups || [];
  const learningModel = data.learning_model;
  const learningModelReady = !!data.official_enabled && !!learningModel?.tools_ready;
  const receiptsFull = !!data.observer_receipts_full;
  const selected = groups.find(group => group.group_openid === state.officialGroup) || groups[0];
  const selectedGroup = selected?.group_openid || '';
  if (selectedGroup !== state.officialGroup) {
    resetJoinRequestState();
    state.officialGroup = selectedGroup;
  }
  function groupLearningState(group) {
    const pendingFull = (group.pending_candidates ?? 0) >= 20;
    const groupCapability = group.capabilities || {};
    const platformCapabilityKnown = groupCapability.status === 'available' && groupCapabilityFresh(groupCapability, 5 * 60);
    const platformReceiveReady = platformCapabilityKnown && groupCapability.recv_msg_setting === 'all';
    const groupLearningReady = !!data.official_enabled && group.learning_enabled && !receiptsFull && !pendingFull
      && learningModelReady && group.full_message_observed && (!platformCapabilityKnown || platformReceiveReady);
    let groupLearningReason = '';
    if (!data.official_enabled) groupLearningReason = 'QQ 官方 Bot 未启用。';
    else if (!group.learning_enabled) groupLearningReason = '';
    else if (pendingFull) groupLearningReason = '待审候选已达每群上限。';
    else if (receiptsFull) groupLearningReason = '全局观察回执已满，暂停新的学习观察。';
    else if (!learningModelReady) groupLearningReason = '当前模型未就绪或未验证工具调用，无法抽取未知问题答案。';
    else if (!group.full_message_observed) {
      if (platformReceiveReady) groupLearningReason = 'QQ 已允许全量接收，等待服务收到首条全量群消息。';
      else if (groupCapability.status === 'whitelist_unavailable' && groupCapabilityFresh(groupCapability, 60 * 60)) {
        groupLearningReason = `全量消息能力查询未开放${groupCapability.error_code ? `（${groupCapability.error_code}）` : ''}，且服务尚未收到全量群消息事件。`;
      } else groupLearningReason = '尚未收到可确认全量观察的群消息事件。';
    } else if (platformCapabilityKnown && !platformReceiveReady) {
      groupLearningReason = `QQ 当前接收模式为 ${groupCapability.recv_msg_setting || '未知'}，全量学习暂不可用。`;
    } else if (!platformCapabilityKnown) groupLearningReason = '平台授权的当前状态未知；服务曾实际收到全量群消息事件。';
    return { pendingFull, groupCapability, platformCapabilityKnown, platformReceiveReady, groupLearningReady, groupLearningReason };
  }
  const list = h('div', { class: 'memory-list' });
  if (!groups.length) list.append(empty('尚未观察到官方群', '群状态只来自服务已经收到的官方群事件。'));
  for (const group of groups) {
    const current = group.group_openid === state.officialGroup;
    const readiness = groupLearningState(group);
    const node = h('article', { class: `memory ${current ? 'selected' : ''}` }, [
      h('div', {}, [h('strong', { text: group.group_openid }), h('p', { text: `学习：${group.learning_enabled ? '开启' : '关闭'} · 待审：${group.pending_candidates ?? 0}/20 · 群管：${group.moderation_enabled ? '开启' : '关闭'}` }), h('div', { class: 'row-actions' }, [tag(group.learning_enabled ? (readiness.groupLearningReady ? '学习就绪' : '等待条件满足') : '学习关闭', readiness.groupLearningReady ? 'green' : 'yellow'), tag(readiness.pendingFull ? '待审已满' : '候选容量可用', readiness.pendingFull ? 'red' : 'green')]), h('div', { class: 'sub', text: `全量消息：${readiness.platformCapabilityKnown ? `${readiness.groupCapability.recv_msg_setting} · ${fmt(readiness.groupCapability.checked_at)}` : (group.full_message_observed ? `曾实际收到 · 最近 ${fmt(group.last_full_message_at)}` : '授权未确认')} · 群管：${group.moderation_enabled ? '开启' : '关闭'}` }), readiness.groupLearningReason ? notice('circle-help', readiness.groupLearningReason) : null]),
      button('查看详情', () => { state.officialGroup = group.group_openid; state.officialCandidateStatus = 'pending'; state.officialCandidateOffset = 0; resetJoinRequestState(); render().catch(reportError); })
    ]);
    list.append(node);
  }
  const groupPaging = h('div', { class: 'row-actions' });
  if (state.officialGroupsHistory.length) {
    groupPaging.append(button('上一页', () => {
      state.officialGroupsCursor = state.officialGroupsHistory.pop() || '';
      state.officialGroup = '';
      resetJoinRequestState();
      render().catch(reportError);
    }));
  }
  if (data.next_cursor) {
    groupPaging.append(button('下一页', () => {
      state.officialGroupsHistory.push(state.officialGroupsCursor);
      state.officialGroupsCursor = data.next_cursor;
      state.officialGroup = '';
      resetJoinRequestState();
      render().catch(reportError);
    }));
  }
  groupPaging.append(button('刷新群列表', () => {
    state.officialGroupsCursor = '';
    state.officialGroupsHistory = [];
    state.officialGroup = '';
    resetJoinRequestState();
    render().catch(reportError);
  }));
  list.append(groupPaging);
  const detail = [];
  if (selected) {
    const capabilities = selected.capabilities || {};
    const persistedJoinStatus = capabilities.join_requests;
    const persistedJoinCheckedAt = Number(capabilities.join_requests_checked_at);
    const persistedJoinTtl = persistedJoinStatus === 'whitelist_unavailable' ? 60 * 60 : 5 * 60;
    const persistedJoinFresh = ['whitelist_unavailable', 'unavailable', 'available'].includes(persistedJoinStatus)
      && groupCapabilityFresh({ checked_at: persistedJoinCheckedAt }, persistedJoinTtl);
    const id = encodeURIComponent(selected.group_openid);
    const learningSwitch = toggle('允许本群知识学习', selected.learning_enabled);
    const moderationSwitch = toggle('启用本群群管理', selected.moderation_enabled);
    async function saveGroupFeature(feature, control, label) {
      const previous = !!selected[feature];
      control.disabled = true;
      try {
        const saved = await api(`/qq/groups/${id}/settings`, {
          method: 'PUT',
          body: JSON.stringify({ [feature]: control.checked })
        });
        showToast(`${label}已${saved[feature] ? '开启' : '关闭'}`);
        await render();
      } catch (error) {
        control.checked = previous;
        throw error;
      } finally {
        control.disabled = false;
      }
    }
    learningSwitch[1].addEventListener('change', guarded(() => saveGroupFeature('learning_enabled', learningSwitch[1], '本群知识学习')));
    moderationSwitch[1].addEventListener('change', guarded(() => saveGroupFeature('moderation_enabled', moderationSwitch[1], '本群群管理')));
    detail.push(section('群功能开关', [
      h('div', { class: 'group-feature-switches' }, [learningSwitch[0], moderationSwitch[0]]),
      notice('circle-help', '面板可切换机器人侧开关；QQ 全量消息接收授权仍需群主在 QQ 官方 Bot 中操作。')
    ]));
    const candidateStatus = select([['pending', '待审'], ['approved', '已批准'], ['rejected', '已拒绝'], ['expired', '已过期']], state.officialCandidateStatus);
    state.officialCandidateStatus = candidateStatus.value;
    const selectedReadiness = groupLearningState(selected);
    const candidateOffset = Math.max(0, state.officialCandidateOffset || 0);
    const pageSize = 20;
    const [candidateData, auditData] = await Promise.all([
      api(`/learning/candidates?group=${id}&status=${encodeURIComponent(candidateStatus.value)}&limit=${pageSize + 1}&offset=${candidateOffset}`).catch(error => ({ error: error.message, candidates: [] })),
      api(`/qq/groups/${id}/audit`).catch(error => ({ error: error.message, audits: [] }))
    ]);
    const audits = auditData.audits || [];
    const candidateList = h('div', { class: 'memory-list' });
    function renderCandidates() {
      candidateList.replaceChildren();
      if (candidateData.error) {
        candidateList.append(notice('circle-help', `候选暂不可读取：${candidateData.error}`));
        return;
      }
      const pageRows = candidateData.candidates || [];
      const hasNext = pageRows.length > pageSize;
      const currentCandidates = pageRows.slice(0, pageSize);
      if (!currentCandidates.length) {
        candidateList.append(empty(candidateOffset ? '当前页没有候选' : (candidateStatus.value === 'pending' ? '本群暂无待审候选' : '该状态下没有候选')));
        const pagination = pageControls(candidateOffset, 0, pageSize, false, offset => {
          state.officialCandidateOffset = offset;
          render().catch(reportError);
        });
        if (pagination) candidateList.append(pagination);
        return;
      }
      currentCandidates.forEach(candidate => {
        const question = input(candidate.question, { maxlength: 1000 });
        const answer = h('textarea', { maxlength: 2000 }); answer.value = candidate.answer;
        const actions = h('div', { class: 'row-actions' });
        if (candidate.status === 'pending') actions.append(button('保存修改', async () => {
          await api(`/learning/candidates/${candidate.id}`, { method: 'PUT', body: JSON.stringify({ question: question.value, answer: answer.value, version: candidate.version }) });
          showToast('候选已修改；群主需重新预览后确认'); await render();
        }, 'primary'));
        actions.append(button('删除候选记录', async () => {
          const note = candidate.status === 'approved' ? '该候选记录会被删除，已批准知识会保留。' : '该候选及审核内容会被删除。';
          if (!confirm(`删除本群候选 #${candidate.id}？${note}此操作不可撤销。`)) return;
          await api(`/learning/candidates/${candidate.id}`, { method: 'DELETE' }); showToast('候选记录已删除');
          const lastKnownItem = currentCandidates.length === 1 && candidateOffset > 0;
          if (lastKnownItem) state.officialCandidateOffset = candidateOffset - pageSize;
          await render();
        }, 'danger'));
        const fields = candidate.status === 'pending' ? h('div', { class: 'form' }, [field('问题', question), field('答案', answer, 'wide')]) : h('div', {}, [h('strong', { text: candidate.question }), h('p', { text: candidate.answer })]);
        candidateList.append(h('article', { class: 'memory' }, [h('div', {}, [h('div', { class: 'memory-meta sub', text: `候选 #${candidate.id} · ${candidate.status} · 到期 ${fmt(candidate.expires_at)} · 版本 ${candidate.version}` }), fields]), actions]));
      });
      const pagination = pageControls(candidateOffset, currentCandidates.length, pageSize, hasNext, offset => {
        state.officialCandidateOffset = offset;
        render().catch(reportError);
      });
      if (pagination) candidateList.append(pagination);
    }
    renderCandidates();
    candidateStatus.addEventListener('change', () => {
      state.officialCandidateStatus = candidateStatus.value;
      state.officialCandidateOffset = 0;
      render().catch(reportError);
    });
    detail.push(section('学习候选', h('div', {}, [field('状态', candidateStatus), candidateList])));
    detail.push(section(
      '群管审计（只读）',
      auditData.error
        ? notice('circle-help', `审计暂不可读取：${auditData.error}`)
        : audits.length
          ? table(
              ['时间', '操作者角色', '动作', '目标', '禁言时长', '结果', '平台错误'],
              audits.map(item => [
                fmt(item.created_at), item.operator_role, item.action, item.target_id,
                item.mute_minutes == null ? '—' : `${item.mute_minutes} 分钟`, item.result, item.platform_error_code ?? '—'
              ])
            )
          : empty('暂无群管操作记录')
    ));
    const receiveAll = capabilities.recv_msg_setting === 'all';
    const capabilityFresh = capabilities.status === 'available' && groupCapabilityFresh(capabilities, 5 * 60);
    const whitelistStatusFresh = capabilities.status === 'whitelist_unavailable' && groupCapabilityFresh(capabilities, 60 * 60);
    const capabilityStatus = capabilityFresh || whitelistStatusFresh ? capabilities.status : 'unknown';
    const lastCapabilityAt = capabilities.checked_at ? fmt(capabilities.checked_at) : '时间未知';
    const observationLabel = !data.official_enabled ? 'QQ 官方 Bot 未启用'
      : !selected.learning_enabled ? '学习已关闭'
        : receiptsFull ? '回执容量已满，暂停新观察'
          : !learningModelReady ? '活动模型工具调用未验证或服务未载入模型'
          : capabilityStatus === 'available'
              ? receiveAll ? (selected.full_message_observed ? `QQ 当前允许全量接收（${lastCapabilityAt}）` : 'QQ 已允许全量接收，等待服务收到首条全量事件') : `当前模式 ${capabilities.recv_msg_setting || '未知'}，需群主授权全量接收`
              : capabilities.status === 'available' && !receiveAll
                ? `最近一次查询（${lastCapabilityAt}）显示 ${capabilities.recv_msg_setting || '非全量'} 接收；状态已过期，${selected.full_message_observed ? '服务曾收到全量群消息' : '尚未收到全量群消息'}`
              : selected.full_message_observed ? '平台能力状态未知；服务曾收到全量群消息事件'
                : whitelistStatusFresh ? `能力查询未开放${capabilities.error_code ? `（${capabilities.error_code}）` : ''}，尚未收到全量事件`
                  : '授权状态未知，等待全量群消息事件';
    const capabilitySummary = table(['项目', '状态'], [
      ['学习开关', selected.learning_enabled ? '开启' : '关闭'],
      ['学习可用性', selectedReadiness.groupLearningReady ? '就绪' : (selectedReadiness.groupLearningReason || '待确认')],
      ['模型工具调用', learningModelReady ? '已验证' : '未就绪'],
      ['全量消息观察', observationLabel],
      ['最近一次平台状态', capabilities.status === 'available' ? `${receiveAll ? '允许全量接收' : `仅接收 ${capabilities.recv_msg_setting || '未知'} 消息`} · ${lastCapabilityAt}${capabilityFresh ? ' · 状态有效' : ' · 状态已过期'}` : (capabilityStatus === 'whitelist_unavailable' ? `状态接口未开放 · ${capabilities.error_code || '无错误码'}${lastCapabilityAt === '时间未知' ? '' : ` · ${lastCapabilityAt}`}` : '未能确认')],
      ['入群申请读取能力', persistedJoinFresh ? `${capabilities.join_requests === 'available' ? '可读取' : (capabilities.join_requests === 'whitelist_unavailable' ? '白名单未开放' : '平台拒绝')} · ${fmt(capabilities.join_requests_checked_at)}${capabilities.join_requests_error_code ? ` · 错误 ${capabilities.join_requests_error_code}` : ''}` : '未检查或缓存已过期'],
      ['回执容量', receiptsFull ? '全局已满' : '可用'],
      ['API 返回的 Bot 群角色', capabilities.bot_member_role || capabilities.member_role || '未知'],
      ['平台错误码', capabilities.error_code || '—'],
      ['最近收到全量事件', selected.last_full_message_at ? fmt(selected.last_full_message_at) : '尚未收到'],
      ['pending 候选', (selected.pending_candidates ?? 0) >= 20 ? '20/20，候选容量已满' : `${selected.pending_candidates ?? 0}/20`],
      ['群管开关', selected.moderation_enabled ? '开启' : '关闭']
    ]);
    detail.push(section('学习与平台能力', capabilitySummary));
    if (seq !== renderSeq || token !== state.token) return;
    const group = selected.group_openid;
    const joinCursor = state.officialJoinCursor || '';
    const hasCachedJoin = state.officialJoinData?.group === group;
    const cachedJoin = hasCachedJoin ? state.officialJoinData.result : null;
    const joinItems = cachedJoin?.items || [];
    const joinErrorTtl = cachedJoin?.capability === 'whitelist_unavailable' ? 60 * 60 : 5 * 60;
    const joinErrorFresh = ['whitelist_unavailable', 'unavailable'].includes(cachedJoin?.capability)
      && groupCapabilityFresh({ checked_at: cachedJoin.checked_at }, joinErrorTtl);
    const joinUnavailable = joinErrorFresh || (!cachedJoin && persistedJoinFresh && persistedJoinStatus !== 'available');
    const joinWhitelistUnavailable = cachedJoin?.capability === 'whitelist_unavailable'
      || (!cachedJoin && persistedJoinFresh && persistedJoinStatus === 'whitelist_unavailable');
    const joinCheckedAt = Number(cachedJoin?.checked_at || persistedJoinCheckedAt);
    const joinErrorCode = cachedJoin?.platform_error_code || capabilities.join_requests_error_code;
    const joinRetryMs = () => joinUnavailable ? Math.max(0, (joinCheckedAt + (joinWhitelistUnavailable ? 60 * 60 : 5 * 60)) * 1000 - Date.now()) : 0;
    const joinRetrySecs = () => Math.ceil(joinRetryMs() / 1000);
    const sameJoinGroup = () => token && token === state.token && state.officialGroup === group;
    const isJoinView = () => sameJoinGroup() && state.page === 'official' && state.officialJoinUpdate === updateJoinControls;
    async function loadJoinRequests(cursor) {
      if (!isJoinView() || state.officialJoinLoading || joinRetrySecs() || officialJoinCooldownMs(group)) return;
      const generation = ++state.officialJoinGeneration;
      const currentRequest = () => sameJoinGroup() && generation === state.officialJoinGeneration;
      state.officialJoinLastReadAt[group] = Date.now();
      state.officialJoinLoading = true;
      updateJoinControls();
      const params = new URLSearchParams();
      if (cursor) params.set('cursor', cursor);
      let result;
      let failure;
      try {
        result = await api(`/qq/groups/${id}/join-requests?${params}`);
      } catch (error) {
        failure = error;
      }
      if (!currentRequest()) return;
      state.officialJoinLoading = false;
      if (failure?.status === 401) throw failure;
      if (failure?.status === 429 || result?.rate_limited) {
        state.officialJoinLastReadAt[group] = Date.now();
        const retryAfterSeconds = Number(result?.retry_after_seconds);
        if (Number.isFinite(retryAfterSeconds) && retryAfterSeconds > panelJoinRequestCooldownSecs) {
          state.officialJoinRetryAfterUntil[group] = Date.now() + Math.min(retryAfterSeconds, 86400) * 1000;
        }
        if (state.page === 'official') showToast('入群申请读取达到频率限制，请稍后重试');
        state.officialJoinUpdate?.();
        return;
      }
      if (failure) result = { error: failure.message, status: failure.status, capability: 'unknown', items: [] };
      state.officialJoinCursor = cursor || '';
      state.officialJoinData = { group, cursor: cursor || '', result };
      if (state.page === 'official') {
        try { await render(); }
        finally { if (currentRequest()) state.officialJoinUpdate?.(); }
      }
    }
    let joinView;
    if (joinUnavailable) joinView = notice('circle-help', '');
    else if (!cachedJoin && persistedJoinFresh) joinView = notice('circle-help', `最近一次平台检查为 ${fmt(capabilities.join_requests_checked_at)}，仍需手动读取申请列表；面板不会自动请求 QQ。`);
    else if (!cachedJoin) joinView = notice('circle-help', '点击“读取入群申请”后，每次从 QQ 读取至多 50 条；面板不会在刷新时重复请求。');
    else if (cachedJoin.error) joinView = notice('circle-help', `入群申请${cachedJoin.status === 503 ? '服务不可用' : '暂时失败'}，平台能力状态未知：${cachedJoin.error}`);
    else if (cachedJoin.capability === 'unknown') joinView = notice('circle-help', `无法确认入群申请能力：${cachedJoin.platform_error_code ? decodePanelError(new Error(`HTTP 200, code ${cachedJoin.platform_error_code}`)) : 'QQ 平台返回暂时性错误'}`);
    else if (cachedJoin.capability !== 'available') joinView = notice('circle-help', `入群申请能力状态：${cachedJoin.capability || '未知'}`);
    else joinView = h('div', {}, [
      joinItems.length ? table(['申请人 OpenID', '申请 ID', '时间'], joinItems.map(item => [item.member_openid, item.request_id, fmt(item.created_at)])) : empty('当前页没有入群申请'),
    ]);
    const canReadNextJoinPage = !!cachedJoin?.next_cursor;
    const joinButtonLabel = canReadNextJoinPage ? '读取下一页（最多 50 条）' : '读取入群申请（最多 50 条）';
    const joinButton = button(joinButtonLabel,
      () => loadJoinRequests(canReadNextJoinPage ? cachedJoin.next_cursor : (hasCachedJoin ? joinCursor : '')),
      'join-request-load', canReadNextJoinPage ? 'chevron-right' : 'refresh-cw');
    const cooldownNotice = notice('circle-help', '入群申请读取有频率限制，冷却结束后可手动重试。');
    function updateJoinControls() {
      if (!isJoinView()) return;
      const delay = officialJoinCooldownMs(group);
      const capabilityDelay = joinRetryMs();
      const retry = joinRetrySecs();
      const label = retry ? `平台限制缓存 · ${retry}秒`
        : state.officialJoinLoading ? '正在读取…'
          : delay ? `读取冷却 · ${Math.ceil(delay / 1000)}秒` : joinButtonLabel;
      joinButton.disabled = !!(retry || delay || state.officialJoinLoading);
      joinButton.title = label;
      joinButton.setAttribute('aria-label', label);
      $('.button-label', joinButton).textContent = label;
      cooldownNotice.classList.toggle('hidden', !delay || !!retry || state.officialJoinLoading);
      if (joinUnavailable) {
        $('.sub', joinView).textContent = retry
          ? `QQ 平台${joinWhitelistUnavailable ? '白名单尚未开通' : '暂不允许读取'}入群申请${joinErrorCode ? `（错误 ${joinErrorCode}）` : ''} · ${joinCheckedAt ? fmt(joinCheckedAt) : '时间未知'}。${retry} 秒后可手动重试。`
          : 'QQ 平台能力缓存已过期，可手动重试。';
      }
      clearTimeout(state.officialJoinRefreshTimer);
      const nextUpdate = Math.min(...[delay, capabilityDelay].filter(value => value > 0));
      state.officialJoinRefreshTimer = Number.isFinite(nextUpdate) ? setTimeout(updateJoinControls, nextUpdate) : null;
    }
    detail.push(section('入群申请（只读）', [joinView, cooldownNotice], joinButton));
    state.officialJoinUpdate = updateJoinControls;
    updateJoinControls();
    const memberOpenId = input('', { placeholder: '来源成员 OpenID', maxlength: 256 });
    const erasePhrase = input('', { placeholder: '输入 DELETE 确认清理学习来源数据' });
    const erase = button('删除该成员学习数据', async () => {
      if (!memberOpenId.value.trim()) throw new Error('请输入来源成员 OpenID');
      if (erasePhrase.value !== 'DELETE') throw new Error('请输入 DELETE 才能确认');
      if (!confirm(`将删除群 ${selected.group_openid} 中与该成员相关的学习候选和派生知识。不会删除聊天记录、个人记忆或群管审计。继续？`)) return;
      const result = await api(`/learning/members/${id}/${encodeURIComponent(memberOpenId.value.trim())}`, { method: 'DELETE', body: JSON.stringify({ confirm: true }) });
      memberOpenId.value = ''; erasePhrase.value = '';
      showToast(`已删除候选 ${result.deleted_candidates} 条、知识 ${result.deleted_knowledge} 条、来源 ${result.deleted_sources} 条`);
      await render();
    }, 'danger');
    detail.push(section('学习来源删除', h('div', { class: 'form' }, [
      notice('circle-help', '仅清理所选群内该成员参与的学习候选、派生知识和来源关系；不会删除聊天历史、个人记忆、运行日志或群管审计。'),
      field('成员 OpenID', memberOpenId), field('确认操作', erasePhrase), h('div', { class: 'form-footer' }, [erase])
    ])));
  }
  content.append(...[
    heading('QQ 群学习与群管理', '可在面板切换各群的学习和群管开关，并维护学习候选。'),
    section('学习可用性', h('div', { class: 'connection-list' }, [
      h('div', { class: 'connection-row' }, [h('div', { class: 'connection-icon' }, [icon('bot')]), h('div', { class: 'connection-copy' }, [h('strong', { text: '官方群渠道' }), h('span', { class: 'sub', text: connectionState === 'webhook_observed' ? 'Webhook 最近收到有效事件' : (state.data.official_connection?.transport ? `传输：${state.data.official_connection.transport}${state.data.official_connection?.checked === false ? ' · 最近状态尚未确认' : ''}` : '传输状态未知') })]), tag(!data.official_enabled ? '未启用' : connectionLabel, ['connected', 'webhook_observed'].includes(connectionState) ? 'green' : (connectionState === 'disconnected' ? 'red' : 'yellow'))]),
      h('div', { class: 'connection-row' }, [h('div', { class: 'connection-icon' }, [icon('brain')]), h('div', { class: 'connection-copy' }, [h('strong', { text: '学习模型' }), h('span', { class: 'sub', text: learningModel ? `${learningModel.label} · ${learningModel.model_id}` : '没有已载入的活动运行时' })]), tag(learningModelReady ? '工具调用已验证' : '未就绪', learningModelReady ? 'green' : 'yellow')]),
      h('div', { class: 'connection-row' }, [h('div', { class: 'connection-icon' }, [icon('database')]), h('div', { class: 'connection-copy' }, [h('strong', { text: '观察回执容量' }), h('span', { class: 'sub', text: '全局 24 小时观察回执上限' })]), tag(receiptsFull ? '已满，停止新观察' : '可用', receiptsFull ? 'red' : 'green')])
    ])),
    data.observer_receipts_full ? section('观察降级', notice('circle-help', '全局学习观察回执达到容量上限。服务会暂停新观察事件，直到过期回执清理出空间。')) : null,
    section('已观察官方群', list), ...detail,
    section('使用说明', notice('shield-check', '知识学习和群管开关可在面板或官方群内命令切换。全量消息接收授权仍需群主在 QQ 侧同意；普通观察仅用于短期内存上下文，模型处理的对话或学习问答会发给配置的服务商。学习候选只能由群主在原群预览、批准或拒绝；群管高风险操作仍需具备相应群角色的成员发起。'))
  ].filter(Boolean));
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
    section('安全设置', notice('shield-check', '管理接口需要 Bearer 管理令牌。QQ 机器人密钥由服务端配置提供；模型 API Key 可在模型页写入服务端受限密钥文件，且不会回显。群聊上下文、人物记忆和会话历史按渠道与会话隔离。'))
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

const views = { overview, chats, persona, memory, models, knowledge, official, stickers, voice, proactive, permissions, system };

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
    state.modelDraftId = '';
    state.modelCreate = false;
    state.modelDrafts = Object.create(null);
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
