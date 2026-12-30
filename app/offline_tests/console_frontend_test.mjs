#!/usr/bin/env node
// 真实前端逻辑离线验收：在 Node vm 中运行 console.html 的内联脚本（假 DOM/RTC/MediaRecorder/fetch/时钟）。
// 不联网、不读取真实凭证、不触碰 8778。
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const HTML_PATH = path.resolve(__dirname, '..', 'console.html');
const HTML = fs.readFileSync(HTML_PATH, 'utf8');
const INLINE_SCRIPT = (() => {
  const start = HTML.lastIndexOf('<script>');
  const end = HTML.indexOf('</script>', start);
  if (start < 0 || end < 0) throw new Error('cannot locate inline script');
  return HTML.slice(start + '<script>'.length, end);
})();

const sleepReal = (ms=0) => new Promise(r => setTimeout(r, ms));
const errors = [];
function recordError(e) { errors.push(e && e.stack ? e.stack : String(e)); }

function makePage(opts = {}) {
  const virtual = { now: 1000, wallBase: 1700000000000 };
  let search = opts.search || '';
  if (!opts.autoOpening && !/[?&]autoopening=/.test(search)) search += (search ? '&' : '?') + 'autoopening=0';
  const timers = [];
  let timerSeq = 1;
  let uuidSeq = 0;
  const fetchCalls = [];
  const alerts = [];
  const confirms = [];
  const beaconCalls = [];
  const mediaCalls = [];
  const rtcEngines = [];
  const logs = [];
  const confirmImpl = opts.confirm !== undefined ? opts.confirm : (() => true);

  function fakeSetTimeout(fn, ms, ...args) {
    const id = { v: timerSeq++ };
    timers.push({ id: id.v, fn, args, due: virtual.now + Math.max(0, Number(ms) || 0), interval: null, cleared: false });
    return id.v;
  }
  function fakeSetInterval(fn, ms, ...args) {
    const id = { v: timerSeq++ };
    const delay = Math.max(1, Number(ms) || 0);
    timers.push({ id: id.v, fn, args, due: virtual.now + delay, interval: delay, cleared: false });
    return id.v;
  }
  function fakeClearTimer(id) {
    const t = timers.find(x => x.id === id);
    if (t) t.cleared = true;
  }
  const FakeDate = class extends Date {
    constructor(...args) { super(...(args.length ? args : [virtual.wallBase + virtual.now])); }
    static now() { return virtual.wallBase + virtual.now; }
  };

  // ---- 解析 HTML，构造最小 DOM ----
  const elements = new Map();
  const classMap = new Map();
  const listenerMap = new Map();
  const windowListeners = new Map();
  const documentListeners = new Map();
  const DEFAULT_VALUES = {
    manualKind: 'normal', addKind: 'normal', cfgEndTime: '60', cfgWrapWarn: '8',
    autoMin: '0.5', autoMax: '8', manualAmount: '30', addAmount: '30', addT: '0',
    transitionDuration: '10', manualSpeaker: '观众', addSpeaker: '观众',
  };

  function parseAttrs(str) {
    const attrs = {};
    const re = /([a-zA-Z_:][-a-zA-Z0-9_:.]*)(?:\s*=\s*"([^"]*)")?/g;
    let m;
    while ((m = re.exec(str))) {
      if (m[1] === '/' || m[1] === 'id') { if (m[1] === 'id' && m[2] !== undefined) attrs.id = m[2]; continue; }
      attrs[m[1]] = m[2] !== undefined ? m[2] : '';
    }
    return attrs;
  }
  function makeElement(tag, attrs = {}) {
    const listeners = new Map();
    const classSet = new Set(String(attrs.class || '').split(/\s+/).filter(Boolean));
    const el = {
      id: attrs.id || '',
      tagName: String(tag).toUpperCase(),
      value: attrs.value !== undefined ? attrs.value : '',
      checked: attrs.checked !== undefined,
      disabled: attrs.disabled !== undefined,
      textContent: '',
      innerHTML: '',
      style: {},
      dataset: {},
      files: [],
      srcObject: null,
      muted: true,
      onclick: null,
      _listeners: listeners,
      addEventListener(type, fn) { if (!listeners.has(type)) listeners.set(type, []); listeners.get(type).push(fn); },
      removeEventListener(type, fn) { const a = listeners.get(type) || []; const i = a.indexOf(fn); if (i >= 0) a.splice(i, 1); },
      dispatchEvent(ev) { return dispatchElement(el, ev && ev.type ? ev.type : ev, ev); },
      click() { if (typeof el.onclick === 'function') return el.onclick({ preventDefault() {} }); return dispatchElement(el, 'click', {}); },
      focus() {},
      pause() {},
      play() { return rtcVideoPlay(el); },
      querySelectorAll() { return []; },
      getAttribute(k) { return attrs[k] !== undefined ? attrs[k] : null; },
      setAttribute(k, v) { attrs[k] = String(v); },
    };
    for (const [k, v] of Object.entries(attrs)) {
      if (k.startsWith('data-')) {
        const key = k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
        el.dataset[key] = v;
      }
    }
    Object.defineProperty(el, 'className', {
      get() { return [...classSet].join(' '); },
      set(v) { classSet.clear(); String(v || '').split(/\s+/).filter(Boolean).forEach(c => classSet.add(c)); },
    });
    el.classList = {
      add(...cs) { cs.forEach(c => classSet.add(c)); },
      remove(...cs) { cs.forEach(c => classSet.delete(c)); },
      toggle(c, force) { if (force === undefined) { if (classSet.has(c)) classSet.delete(c); else classSet.add(c); } else if (force) classSet.add(c); else classSet.delete(c); },
      contains(c) { return classSet.has(c); },
    };
    return el;
  }
  const tagRe = /<([a-zA-Z][a-zA-Z0-9]*)([^>]*)>/g;
  let tm;
  while ((tm = tagRe.exec(HTML))) {
    const tag = tm[1].toLowerCase();
    if (['script', 'style', 'link', 'meta', 'head', 'html', 'body', 'option'].includes(tag)) continue;
    const attrs = parseAttrs(tm[2]);
    if (!attrs.id) continue;
    const el = makeElement(tag, attrs);
    if (DEFAULT_VALUES[attrs.id] !== undefined) el.value = DEFAULT_VALUES[attrs.id];
    elements.set(attrs.id, el);
  }
  // 补齐脚本会访问但 HTML 未带 id 的元素
  const stub = makeElement('div', {});
  for (const m of INLINE_SCRIPT.matchAll(/el\('([^']+)'\)/g)) {
    if (!elements.has(m[1])) elements.set(m[1], makeElement('div', { id: m[1] }));
  }
  // tabs / panes 结构
  const groups = [];
  const tabs = [];
  const tabGroupRe = /<div class="tabs" data-group="([^"]+)">([\s\S]*?)<\/div>/g;
  let gm;
  while ((gm = tabGroupRe.exec(HTML))) {
    const groupName = gm[1];
    const g = makeElement('div', { class: 'tabs', 'data-group': groupName });
    const groupTabs = [];
    for (const bm of gm[2].matchAll(/<button class="tab[^"]*" data-pane="([^"]+)"/g)) {
      const tab = makeElement('button', { class: 'tab', 'data-pane': bm[1], 'data-group': groupName });
      tab.dataset.pane = bm[1]; tab.dataset.group = groupName;
      groupTabs.push(tab); tabs.push(tab);
    }
    g._tabs = groupTabs;
    g.querySelectorAll = (sel) => (sel === '.tab' ? groupTabs : []);
    groups.push(g);
  }
  const panes = [...elements.values()].filter(e => e.classList.contains('pane'));
  // 为 tab/group 保存到 map 方便查询
  const allTabs = tabs;
  const document = {
    getElementById(id) {
      if (!elements.has(id)) elements.set(id, makeElement('div', { id }));
      return elements.get(id);
    },
    querySelector(sel) {
      if (sel === 'meta[name="console-token"]') return { content: opts.token || 'test-token' };
      let m = sel.match(/^\.tabs\[data-group="([^"]+)"\](?: \.tab\[data-pane="([^"]+)"\])?$/);
      if (m) {
        const g = groups.find(x => x.dataset.group === m[1]);
        if (!g) return null;
        if (m[2]) return g._tabs.find(t => t.dataset.pane === m[2]) || null;
        return g;
      }
      m = sel.match(/^\.pane\[data-group="([^"]+)"\]$/);
      if (m) return panes.find(p => p.dataset.group === m[1]) || null;
      if (sel === '.tabs[data-group="input"] .tab[data-pane="emitter"]') {
        const g = groups.find(x => x.dataset.group === 'input');
        return g ? g._tabs.find(t => t.dataset.pane === 'emitter') : null;
      }
      return null;
    },
    querySelectorAll(sel) {
      if (sel === '.tabs') return groups;
      if (sel === '.tab') return allTabs;
      if (sel === '.pane') return panes;
      let m = sel.match(/^\.pane\[data-group="([^"]+)"\]$/);
      if (m) return panes.filter(p => p.dataset.group === m[1]);
      if (sel === '.tabs[data-group="input"] .tab') {
        const g = groups.find(x => x.dataset.group === 'input');
        return g ? g._tabs : [];
      }
      return [];
    },
    addEventListener(type, fn) { if (!documentListeners.has(type)) documentListeners.set(type, []); documentListeners.get(type).push(fn); },
    createElement(tag) { return makeElement(tag, {}); },
  };
  function dispatchElement(el, type, ev = {}) {
    if (!el) return;
    const list = (el._listeners && el._listeners.get(type)) || [];
    for (const fn of list.slice()) { try { fn(ev); } catch (e) { recordError(e); } }
    const handler = el['on' + type];
    if (typeof handler === 'function') { try { return handler(ev); } catch (e) { recordError(e); } }
  }
  function emitWindow(type, ev = {}) {
    for (const fn of (windowListeners.get(type) || []).slice()) { try { fn(ev); } catch (e) { recordError(e); } }
  }

  // ---- 假 RTC / 媒体 ----
  const video = elements.get('remoteVideo') || document.getElementById('remoteVideo');
  let videoPlayReject = opts.videoPlayReject || false;
  function rtcVideoPlay(el) {
    if (videoPlayReject) return Promise.reject(new Error('NotAllowedError'));
    return Promise.resolve();
  }
  class FakeRtcEngine {
    constructor() {
      this.handlers = new Map();
      this.calls = [];
      this.destroyed = false;
      this.behavior = Object.assign({
        supported: true, join: null, missing: [], publishError: null, roleError: null,
      }, opts.rtc || {});
      this.publishedAudio = null; this.publishedVideo = null;
      for (const m of (this.behavior.missing || [])) this[m] = undefined;
      rtcEngines.push(this);
    }
    static isSupported() { return Promise.resolve({ support: (opts.rtc && opts.rtc.supported === false) ? false : true }); }
    static getInstance() {
      if (!FakeRtcEngine.current || FakeRtcEngine.current.destroyed) FakeRtcEngine.current = new FakeRtcEngine();
      return FakeRtcEngine.current;
    }
    _missing(m) { return (this.behavior.missing || []).includes(m); }
    setParameter(s) { this.calls.push(['setParameter',s]); }
    on(event, cb) { if (this._missing('on')) throw new Error('no on'); this.handlers.set(event, cb); this.calls.push(['on', event]); }
    emit(event, ...args) { const cb = this.handlers.get(event); if (cb) return cb(...args); }
    setChannelProfile(v) { if (this.behavior.roleError) throw new Error(this.behavior.roleError); this.calls.push(['setChannelProfile', v]); }
    setClientRole(v) { if (this.behavior.roleError) throw new Error(this.behavior.roleError); this.calls.push(['setClientRole', v]); }
    setDefaultSubscribeAllRemoteAudioStreams(v) { if (this._missing('setDefaultSubscribeAllRemoteAudioStreams')) return Promise.reject(new Error('missing')); this.calls.push(['subAudio', v]); return Promise.resolve(); }
    setDefaultSubscribeAllRemoteVideoStreams(v) { if (this._missing('setDefaultSubscribeAllRemoteVideoStreams')) return Promise.reject(new Error('missing')); this.calls.push(['subVideo', v]); return Promise.resolve(); }
    joinChannel(token, uid) { this.calls.push(['joinChannel', token, uid]); if (this.behavior.join) return this.behavior.join(token, uid); return Promise.resolve(); }
    leaveChannel() { if (this._missing('leaveChannel')) throw new Error('missing leaveChannel'); this.calls.push(['leaveChannel']); }
    destroy() { if (this._missing('destroy')) throw new Error('missing destroy'); this.calls.push(['destroy']); this.destroyed = true; }
    publishLocalAudioStream(v) { if (this._missing('publishLocalAudioStream')) return Promise.reject(new Error('missing')); if (this.behavior.publishError) return Promise.reject(new Error(this.behavior.publishError)); this.publishedAudio = v; this.calls.push(['publishAudio', v]); return Promise.resolve(); }
    publishLocalVideoStream(v) { if (this._missing('publishLocalVideoStream')) return Promise.reject(new Error('missing')); if (this.behavior.publishError) return Promise.reject(new Error(this.behavior.publishError)); this.publishedVideo = v; this.calls.push(['publishVideo', v]); return Promise.resolve(); }
    stopPreview() { this.calls.push(['stopPreview']); return Promise.resolve(); }
    setRemoteViewConfig(v, uid, type) { this.calls.push(['setRemoteViewConfig', uid, type]); }
  }
  FakeRtcEngine.current = null;
  const AliRtcEngine = FakeRtcEngine;

  // 麦克风 / 录音
  const media = {
    getUserMediaCalls: [],
    getUserMediaImpl: null,
    streams: [],
    recorders: [],
    lastStream: null,
  };
  function makeStream() {
    const tracks = [{ kind: 'audio', stopped: false, stop() { this.stopped = true; } }];
    const stream = { getTracks: () => tracks, tracks };
    media.streams.push(stream); media.lastStream = stream;
    return stream;
  }
  class FakeMediaRecorder {
    constructor(stream, options = {}) {
      this.stream = stream;
      this.mimeType = options.mimeType || 'audio/webm';
      this.state = 'inactive';
      this.ondataavailable = null; this.onstop = null;
      this.chunksPushed = 0;
      media.recorders.push(this);
    }
    start() { this.state = 'recording'; }
    stop() {
      if (this.state === 'inactive') return;
      this.state = 'inactive';
      if (this.ondataavailable && this.chunksPushed === 0) {
        this.ondataavailable({ data: new Blob([new Uint8Array(128)], { type: this.mimeType }) });
      }
      this.chunksPushed++;
      if (this.onstop) this.onstop();
    }
  }
  const navigator = {
    mediaDevices: {
      getUserMedia(constraints) {
        media.getUserMediaCalls.push(constraints);
        if (media.getUserMediaImpl) return media.getUserMediaImpl(constraints);
        return Promise.resolve(makeStream());
      },
    },
    sendBeacon(url, body) {
      beaconCalls.push({ url, body });
      return true;
    },
  };

  // ---- fetch 模拟 ----
  const defaultFetch = async (url, init = {}) => {
    if (url === '/api/session') {
      return mkResp(200, { ok: true, active: false, state: 'idle', status: 'idle', verify_required: false, version: 'v0.1-demo-20261226' });
    }
    return mkResp(200, { ok: true });
  };
  function mkResp(status, data) {
    return { ok: status >= 200 && status < 300, status, json: async () => data, text: async () => JSON.stringify(data) };
  }
  const fetchImpl = opts.fetch || defaultFetch;
  async function fetchWrapper(url, init = {}) {
    const headers = init.headers;
    let token = null;
    try { if (headers && typeof headers.get === 'function') token = headers.get('X-Console-Token'); } catch (e) {}
    const rec = { url, method: (init.method || 'GET').toUpperCase(), body: init.body, token, init };
    fetchCalls.push(rec);
    const resp = await fetchImpl(url, init, rec);
    if (!resp || typeof resp.json !== 'function') throw new Error('bad fake response for ' + url);
    return resp;
  }

  const localStorageData = new Map();
  if (opts.config) localStorageData.set("vidus3_public_config_v2", JSON.stringify(opts.config));
  if (opts.scenario) localStorageData.set("vidus3_public_scenario_v2", JSON.stringify(opts.scenario));
  const localStorage = {
    getItem(k) { return localStorageData.has(k) ? localStorageData.get(k) : null; },
    setItem(k, v) { localStorageData.set(k, String(v)); },
    removeItem(k) { localStorageData.delete(k); },
    clear() { localStorageData.clear(); },
  };
  const listeners = windowListeners;
  const sandbox = {
    console: { log() {}, warn() {}, error(...a) { logs.push(a.join(' ')); } },
    Date: FakeDate,
    performance: { now: () => virtual.now },
    setTimeout: fakeSetTimeout, clearTimeout: fakeClearTimer,
    setInterval: fakeSetInterval, clearInterval: fakeClearTimer,
    fetch: fetchWrapper, Headers, Blob, URL: Object.assign(URL, { createObjectURL: () => 'blob:test', revokeObjectURL() {} }),
    document, navigator, location: { search, href: 'http://127.0.0.1:1/console.html' },
    localStorage, alert(msg) { alerts.push(String(msg)); }, confirm(msg) { confirms.push(String(msg)); return confirmImpl(msg); },
    crypto: { randomUUID: () => 'uuid-' + (++uuidSeq) },
    MediaRecorder: FakeMediaRecorder,
    AliRtcEngine,
    addEventListener(type, fn) { if (!windowListeners.has(type)) windowListeners.set(type, []); windowListeners.get(type).push(fn); },
    removeEventListener(type, fn) { const a = windowListeners.get(type) || []; const i = a.indexOf(fn); if (i >= 0) a.splice(i, 1); },
    dispatchEvent() {}, requestAnimationFrame(fn) { return fakeSetTimeout(fn, 16); },
    URLSearchParams, Promise, Map, Set, JSON, Math, Number, String, Array, Object, Error, TypeError, RegExp,
  };
  sandbox.window = sandbox;
  sandbox.globalThis = sandbox;
  const ctx = vm.createContext(sandbox);
  const scriptWithHook = INLINE_SCRIPT + `\n;globalThis.__test = { get state(){ return state; }, get ptt(){ return ptt; }, get pttActive(){ return pttActive(); }, call(name, ...args){ return globalThis[name](...args); }, get logs(){ return state.logs; } };\n`;
  try { vm.runInContext(scriptWithHook, ctx, { filename: 'console.html' }); } catch (e) { recordError(e); throw e; }
  const testApi = vm.runInContext('__test', ctx);

  async function flush(n = 8) {
    for (let i = 0; i < n; i++) await new Promise(res => setImmediate(res));
  }
  async function advance(ms) {
    const end = virtual.now + Number(ms || 0);
    let guard = 0;
    while (true) {
      const candidates = timers.filter(t => !t.cleared && t.due <= end).sort((a, b) => a.due - b.due || a.id - b.id);
      const due = candidates[0];
      if (!due) break;
      virtual.now = due.due;
      if (due.interval) due.due = virtual.now + due.interval; else due.cleared = true;
      let ret;
      try { ret = due.fn(...due.args); } catch (e) { recordError(e); }
      if (ret && typeof ret.then === 'function') { try { await ret; } catch (e) { recordError(e); } }
      await flush(3);
      if (++guard > 5000) throw new Error('timer loop guard');
    }
    virtual.now = end;
    await flush(5);
  }
  function getEl(id) { return document.getElementById(id); }
  function click(id) { const e = getEl(id); e.click(); }
  function setChecked(id, val) { const e = getEl(id); e.checked = val; e.dispatchEvent({ type: 'change' }); }
  function fireVideoPlaying() { dispatchElement(video, 'playing', {}); }
  function emitWindowEvent(type) { emitWindow(type, {}); }
  function rtc() { return FakeRtcEngine.current; }
  function confirmLast() { return confirms[confirms.length - 1]; }
  function fetchCallsFor(url, method) {
    return fetchCalls.filter(c => c.url === url && (!method || c.method === method));
  }
  function parseBody(rec) {
    try { return typeof rec.body === 'string' ? JSON.parse(rec.body) : rec.body; } catch (e) { return rec.body; }
  }
  async function bodyText(rec) {
    const b = rec && rec.body;
    if (!b) return '';
    if (typeof b === 'string') return b;
    if (typeof b.text === 'function') return await b.text();
    return String(b);
  }
  function state() { return testApi.state; }
  function ptt() { return testApi.ptt; }
  function call(name, ...args) { return testApi.call(name, ...args); }

  return {
    ctx, sandbox, document, elements, groups, tabs, panes, video, navigator, media, rtcEngines,
    fetchCalls, alerts, confirms, beaconCalls, logs, errors,
    state, ptt, call, getEl, click, setChecked, fireVideoPlaying, emitWindowEvent, rtc, confirmLast,
    fetchCallsFor, parseBody, bodyText, flush, advance, AliRtcEngine,
    mkResp, defaultFetch, recordError,
  };
}

function assert(cond, msg) { if (!cond) throw new Error('ASSERT: ' + msg); }
function eq(a, b, msg) { if (a !== b) throw new Error(`ASSERT ${msg || ''}: expected ${JSON.stringify(b)}, got ${JSON.stringify(a)}`); }
function includes(str, sub, msg) { if (!String(str).includes(sub)) throw new Error(`ASSERT ${msg || ''}: ${JSON.stringify(str)} does not include ${JSON.stringify(sub)}`); }

// 构造真实会话 mock 后端：可配置 start/session/heartbeat/turn/stop 返回
function makeRealBackend(overrides = {}) {
  const maxSeconds = overrides.maxSeconds ?? 0;
  const state = {
    sessionId: overrides.sessionId || 'sess-1',
    requestId: null,
    liveId: 'live-1',
    startCalls: 0,
    sessionCalls: 0,
    stopCalls: 0,
    heartbeatCalls: 0,
    turnCalls: [],
    interruptCalls: [],
    verifyCalls: 0,
    startResponse: null,
    stopResponse: null,
    heartbeatResponse: null,
    turnResponse: null,
    active: false,
  };
  const fetch = async (url, init = {}, rec = {}) => {
    let body = {};
    try { body = typeof init.body === 'string' ? JSON.parse(init.body) : {}; } catch (e) {}
    if (url === '/api/session') {
      state.sessionCalls++;
      if (state.active && state.sessionId) {
        return {
          ok: true, status: 200, json: async () => ({
            ok: true, active: true, state: 'active', status: 'on_live', version: 'v0.1-demo-20261226',
            session_id: state.sessionId, live_id: state.liveId, request_id: state.requestId,
            started_at: Date.now() / 1000, max_session_seconds: maxSeconds, generation: 0,
            managed_rtc: { provider: 'artc', channel_id: 'ch', user_id: 'u', token: 'rtc-token-should-not-leak' },
          }),
        };
      }
      return { ok: true, status: 200, json: async () => ({ ok: true, active: false, state: 'ended', status: 'ended', max_session_seconds: maxSeconds, verify_required: false, version: 'v0.1-demo-20261226' }) };
    }
    if (url === '/api/vidu/start') {
      state.showConfig = body.show_config;
      state.startCalls++;
      state.requestId = body.request_id;
      if (overrides.start) return overrides.start(body, state);
      state.sessionId = overrides.sessionId || ('sess-' + state.startCalls);
      state.liveId = 'live-' + state.startCalls;
      state.active = true;
      return { ok: true, status: 200, json: async () => ({
        ok: true, active: true, state: 'active', status: 'on_live', version: 'v0.1-demo-20261226',
        session_id: state.sessionId, live_id: state.liveId, request_id: body.request_id,
        started_at: Date.now() / 1000, max_session_seconds: maxSeconds, generation: 0,
        managed_rtc: { provider: 'artc', channel_id: 'ch', user_id: 'u', token: 'rtc-token-should-not-leak' },
      }) };
    }
    if (url === '/api/vidu/heartbeat') {
      state.heartbeatCalls++;
      if (overrides.heartbeat) return overrides.heartbeat(body, state);
      return { ok: true, status: 200, json: async () => ({
        ok: true, active: true, state: 'active', status: 'on_live', verify_required: false,
        session_id: state.sessionId, lease_updated: body.session_id === state.sessionId,
        stale: body.session_id !== state.sessionId, max_session_seconds: maxSeconds,
      }) };
    }
    if (url === '/api/vidu/stop') {
      state.stopCalls++;
      if (overrides.stop) return overrides.stop(body, state);
      state.active = false;
      return { ok: true, status: 200, json: async () => ({
        ok: true, active: false, state: 'ended', status: 'ended', ended: true, verify_required: false,
        session_id: state.sessionId, live_id: state.liveId, billed_seconds: 6, credits_cost: 6,
        stale: false, idempotent: false,
      }) };
    }
    if (url === '/api/vidu/interrupt') {
      state.interruptCalls.push(body);
      if (overrides.interrupt) return overrides.interrupt(body, state);
      return { ok: true, status: 200, json: async () => ({
        ok: true, interrupted: true, type7_sent: true, local_revoked: true, already_interrupted: false,
        session_id: body.session_id, target_turn_id: body.turn_id,
      }) };
    }
    if (url === '/api/turn') {
      state.turnCalls.push(body);
      if (overrides.turn) return overrides.turn(body, state);
      return { ok: true, status: 200, json: async () => ({
        ok: true, say: '真实回复：' + ((body.focus && body.focus.events[0] && body.focus.events[0].text) || ''),
        action: 'nod', emotion: 'happy', song: false, song_available: false, song_requested: false,
        audio_duration_s: 1.0, session_id: body.session_id, turn_id: body.turn_id, request_id: body.request_id,
        status: 'playing', timings: { llm_s: 0.01, tts_s: 0.01, total_to_play_s: 0.02 },
      }) };
    }
    if (url === '/api/vidu/verify') {
      state.verifyCalls++;
      if (overrides.verify) return overrides.verify(body, state);
      return { ok: true, status: 200, json: async () => ({ ok: true, active: false, state: 'ended', status: 'ended', verify_required: false, live_id_checked: state.liveId, query_ok: true, http_status: 200, version: 'v0.1-demo-20261226' }) };
    }
    if (url === '/api/voice') {
      if (overrides.voice) return overrides.voice(body, rec, state);
      return { ok: true, status: 200, json: async () => ({ ok: true, text: '这是语音', bytes: 128, asr_total_s: 0.2, input_audio_s: 1.0 }) };
    }
    return { ok: true, status: 200, json: async () => ({ ok: true }) };
  };
  return { fetch, state };
}

async function enterRealMode(page, options = {}) {
  page.click('btnViduConnect');
  await page.advance(0);
  await page.flush(12);
  assert(page.state().realMode, 'expected realMode after connect');
  if (options.fireFrame !== false) page.fireVideoPlaying();
}

const tests = [];
function test(name, fn) { tests.push({ name, fn }); }

// One real scheduling decision, four views. Scripted arrivals, no generated host lines.
function replayAudienceViews(relay = false) {
  const p = makePage({});
  const s = p.state();
  const rows = [
    [0,'小陈','我今天请了病假去迪士尼'], [2,'阿杰','好家伙'],
    [3,'小陈','碰到我领导了'], [4,'七喜','哈哈哈哈哈哈'],
    [5,'老王','你领导怎么也没上班'], [6,'小陈','他早上在群里说今天去上海见个大客户'],
    [7,'路人甲','主播哪里人'], [8,'路人乙','666666'],
    [9,'小陈','他现在在排队跟玲娜贝儿合影'], [10,'米粒','完了完了'],
    [11,'小陈','主播我要不要过去打个招呼啊？'], [17,'小陈','他对我比了个嘘的手势']
  ];
  if (relay) rows[5] = [6,'阿杰','我是小陈的同事，他领导说去上海见大客户'];
  s.events = p.call('parseScenarioText', JSON.stringify(rows.map(([t,speaker,text]) => ({t,speaker,text}))));
  const steps = [];
  for (const now of [0,3,11]) {
    s.clock = now;
    for (const e of s.events) if (e.status === 'scheduled' && e.t <= now) e.status = 'pending';
    const f = p.call('selectFocus');
    eq(f.events[0].t, now);
    const step = {now};
    const before = JSON.stringify(s.events);
    for (const mode of ['focus','window','clues','linked']) {
      p.getEl('roomMode').value = mode;
      f.room = p.call('roomSnapshot', f);
      if (f.room.reasons) step[mode+'Reasons'] = f.room.reasons;
      step[mode] = {kind:f.kind, ...p.call('audiencePayload', f)};
      eq(JSON.stringify(s.events), before);
    }
    step.reasons = step.cluesReasons;
    steps.push(step);
  }
  return steps;
}

test('indexed clustering keeps the earliest matching group even after a bridge', () => {
  const p = makePage({});
  const input = ['上台','跳舞','上台跳舞','跳舞','哈','哈','哈哈','！','！','aBCde','abcdF'];
  const groups = p.call('clusterNormals',input.map((text,id)=>({text,id})));
  eq(groups.map(g=>g.map(x=>x.id).join(',')).join('/'),'0,2,3/1/4,5/6/7/8/9,10');
});

test('D retains a related correction displaced by votes without changing B, C or the queue', () => {
  const p = makePage({}), s = p.state();
  s.clock = 20;
  const f = {kind:'normal',events:[{id:90,t:19,speaker:'小七',text:'主播帮忙确认一下入场从哪个门走？'}]};
  s.events = Array.from({length:80},(_,i)=>({id:i+1,t:10+i/10,speaker:'观众'+i,kind:'normal',status:'pending',text:'111'}));
  s.events[0].text = '@小七 更正，入场改在西门';
  s.events[1].text = '@小七姐 更正，入场改在北门';
  s.events[2].text = '@小七 更正，比赛改在明天';
  const snap = mode => {p.getEl('roomMode').value = mode;return p.call('roomSnapshot',f)};
  eq(snap('window').events.length,60);
  eq(snap('clues').events.length,0);
  const view = snap('linked');
  eq(view.events.map(e=>e.id).join(','),'1');
  includes(view.reasons[0],'早到更正');
  assert(s.events.every(e=>e.status==='pending'));
  for (const status of ['selected','failed']) {
    s.events[0].status=status;
    eq(snap('linked').events.length,0);
  }
  s.events[0].status='pending';
  s.roomThemeCut=11;
  eq(snap('linked').events.length,0);
  s.roomThemeCut=null;
  s.events[0].t=5;
  eq(snap('linked').events.length,0);
});

test('D uses a public phrase behind a named story, not private details or unrelated mentions', () => {
  const p = makePage({}), s = p.state();
  s.clock=6;
  p.getEl('roomMode').value='linked';
  const f={kind:'normal',events:[{id:7,t:6,speaker:'锅盖',text:'所以大客户是谁啊？'}]};
  const ask = (...lines) => {
    s.events=lines.map((text,i)=>({id:1+i,text,t:2+i,speaker:'来客'+i,status:'pending',kind:'normal'}));
    return p.call('roomSnapshot',f).events.length;
  };
  const story='我是小陈的同事，领导去见大客户';
  eq(ask(story),1);
  eq(ask(story, '我是阿甲的同事，大客户来访'),0);
  eq(ask(story+'，真名别说'),0);
  eq(ask(story+' @小陈'),0);
  eq(ask('我是大客户的朋友，只是来打卡'),0);
  f.events[0].text='所以我也是大客户吗？';
  eq(ask(story),0);
});

test('four views preserve the main question and isolate two earlier details', () => {
  const steps = replayAudienceViews();
  const {focus,window,clues} = steps.at(-1);
  eq(JSON.stringify(focus.events), JSON.stringify(clues.events));
  eq(JSON.stringify(window.events), JSON.stringify(clues.events));
  eq(window.room.events.length, 10);
  eq(clues.room.events.map(e => e.id).join(','), '6,9');
  eq(steps[0].clues.room.events.length, 0);
  assert(!JSON.stringify(steps).includes('嘘的手势'));
  assert(!JSON.stringify(clues).includes('reasons'));
});

test('D can attribute an explicit relay without changing the focus or admitting a future message', () => {
  const {focus, clues, linked, linkedReasons} = replayAudienceViews(true).at(-1);
  eq(JSON.stringify(focus.events), JSON.stringify(linked.events));
  eq(clues.room.events.map(e=>e.id).join(','), '9');
  eq(linked.room.events.map(e=>e.id).join(','), '6,9');
  eq(linkedReasons[0], '明确点名');
  assert(!JSON.stringify(linked).includes('Reasons'));
});

test('D keeps a linked place and its source together, rejecting a separate story', () => {
  const p = makePage({}), s = p.state();
  p.getEl('roomMode').value = 'linked';
  s.clock = 20;
  const f = {kind:'normal', events:[{id:9,t:20,speaker:'小秋',text:'那还赶得上吗？'}]};
  const make = (id, speaker, text) => ({id, speaker, text, t:10+id, kind:'normal', status:'pending'});
  s.events = [make(1,'小秋','在去南湖剧场的路上'), make(2,'阿凡','南湖剧场推迟开场了'),
    make(3,'大树','我去另一家剧场看戏'), make(4,'甲','@小秋秋 南湖剧场见')];
  const snap = () => p.call('roomSnapshot', f);
  eq(snap().events.map(e=>e.id).join(','), '1,2');
  includes(snap().reasons[1], '#1');
  s.events[0].status = 'selected';
  eq(snap().events.length, 0);
  s.events[0].status = 'pending';
  s.events.push(make(5,'小白','@小秋 带上票'));
  eq(snap().events.map(e=>e.id).join(','), '1,5');
  s.events[4].status = 'failed';
  s.events[0].t = 5;
  eq(snap().events.length, 0);
  for (const kind of ['opening','idle_topic','closing']) eq(p.call('roomSnapshot',{...f,kind}),undefined);
});

test('reserve selector restores legacy choices and saves mutually exclusive modes', () => {
  for(const [config, expected] of [[{},'base'],[{tailReserve:true},'tail'],[{audioReserve:false},'base']]){
    const p=makePage({config});
    eq(p.getEl('cfgReserveMode').value,expected);
    eq(p.getEl('cfgReserveMode').disabled,config.audioReserve===false);
  }
  const p=makePage({config:{tailReserve:true}});
  p.getEl('cfgReserveMode').value='whole';
  p.click('btnSaveConfig');
  const config=JSON.parse(p.sandbox.localStorage.getItem('vidus3_public_config_v2'));
  eq(config.wholeReserve,true);
  eq(config.tailReserve,false);
  eq(makePage({config}).getEl('cfgReserveMode').value,'whole');
});

test('audio reserve can be disabled and stable playback panels do not redraw', () => {
  const p=makePage({}), s=p.state();
  eq(p.call('readConfigFromUI').audioReserve,true);
  eq(p.call('readConfigFromUI').tailReserve,false);
  eq(p.call('readConfigFromUI').viewerTcp,true);
  p.getEl('cfgReserveMode').value='tail';
  eq(p.call('readConfigFromUI').tailReserve,true);
  p.getEl('cfgReserveMode').value='whole';
  p.setChecked('cfgAudioReserve',false);
  p.getEl('cfgAudioReserve').onchange();
  eq(p.getEl('cfgReserveMode').disabled,true);
  eq(p.call('readConfigFromUI').wholeReserve,false);
  eq(p.call('readConfigFromUI').tailReserve,false);
  p.click('btnSaveConfig');
  eq(p.call('deliveryConfig',s.config).audioReserve,false);
  let writes=0;
  for (const id of ['focusCard','statGrid']) {
    const node=p.getEl(id);
    let content=node.innerHTML;
    Object.defineProperty(node,'innerHTML',{get:()=>content,set:v=>{writes++;content=v}});
  }
  s.focus={kind:'normal',events:[{speaker:'阿左',text:'我妈给我带了三袋橘子'}]};
  s.speaking={real:true,reply:'这一路够吃了'};
  p.call('renderAll');
  const first=writes;
  for(let i=0;i<25;i++) p.call('renderAll');
  eq(writes,first);
  s.speaking.reply='全车都知道你妈疼你了';
  p.call('renderAll');
  eq(writes,first+1);
  includes(p.getEl('focusCard').innerHTML,'全车');
});

test('frame diagnostics isolate the active visible turn and include audio packet timing', () => {
  const p=makePage({}), s=p.state(), v=p.getEl('remoteVideo');
  let callback, canceled;
  v.requestVideoFrameCallback=fn=>{callback=fn; return 42;};
  v.cancelVideoFrameCallback=id=>{canceled=id;};
  s.viduJoined=true;
  s.speaking={turnId:'a'};
  p.call('watchTurnFrames',s.speaking);
  callback(1050,{presentationTime:1040,receiveTime:804}); callback(1700,{presentationTime:1680,receiveTime:1476});
  eq(s.speaking.frames.receiveGap,672);
  eq(s.speaking.frames.presentationGap,640);
  p.call('finishRealPlaybackFromBackend','old',{});
  eq(canceled,undefined);
  p.call('finishRealPlaybackFromBackend','a',{status:'sent',pacing:{max_gap_s:0.107}});
  eq(canceled,42);
  assert(s.logs.some(line=>line.includes('最长间隔 650 ms')&&line.includes('共 1 次')&&line.includes('107 ms')));
  s.speaking={turnId:'next'};
  callback(2500);
  eq(s.speaking.frames,undefined);
});

test('voice uses public views and preserves priority, controls and posture selection', async () => {
  const p=makePage({}), s=p.state();
  await p.flush(10);
  eq(p.call('readConfigFromUI').speakingMotion,'classic');
  p.getEl('cfgSpeakingMotion').value='relaxed';
  eq(p.call('readConfigFromUI').speakingMotion,'relaxed');
  s.clock=12;
  const row={id:1, t:8, kind:'paid', status:'pending', speaker:'老周', text:'我开花店的', amount:5};
  s.events=[row,{...row,id:2,text:'花束订单排满了'}, {...row,id:3,text:'别念我的地址'},
    {...row,id:4, t:11,kind:'voice',speaker:'主人',text:'老周刚才说了什么？'}];
  const f=p.call('selectFocus');
  eq(f.kind,'voice');
  for (const mode of ['window','clues','linked']) {
    p.getEl('roomMode').value=mode;
    eq(p.call('roomSnapshot',f).events.map(e=>e.id).join(','),'1,2');
  }
  eq(row.status,'pending');
  p.getEl('roomMode').value='focus';
  eq(p.call('roomSnapshot',f).mode,'focus');
  f.events[0].text='停一下';
  eq(p.call('roomSnapshot',f),undefined);
});

test('D handles ordered corrections without merging unrelated viewers, topics or requests', () => {
  const p = makePage({}), s = p.state();
  p.getEl('roomMode').value = 'linked';
  s.clock = 10;
  const f = {kind:'normal', events:[{id:8,t:10,speaker:'北北',text:'那我去彩排还来得及吗？'}]};
  s.events = ['彩排地点在广场','更正，彩排地点在礼堂','更正，比分是三比二','@北北东 彩排提前','我的彩排取消了','彩排要带什么？']
    .map((text,i)=>({id:i+1,t:9,speaker:i<3?'北北':'其他人',text,kind:'normal',status:'pending'}));
  eq(p.call('roomSnapshot', f).events.map(e=>e.id).join(','),'2');
  f.events[0].text = '更正，彩排地点在操场，怎么过去？';
  eq(p.call('roomSnapshot', f).events.length,0);
  p.call('resetSimulation');
  eq(p.call('roomSnapshot', f).events.length,0);
});

test('D timeline selects ordinary audience replies between turns and isolates a theme switch', async () => {
  const scenario = [
    [0,'小竹','主播周末去哪玩？'],[0.6,'木木','我在去南湖剧场的路上'],
    [1,'同城','南湖剧场通知推迟开场'],[2.7,'木木','那我还赶得上吗？'],
    [4,'小可','@木木 记得带门票'],[5,'木木','夜宵投几号啊？'],
    [7,'小可','@木木 二号火锅'],[8,'木木','主播能再说下规则吗？']
  ].map(([t,speaker,text])=>({t,speaker,text,kind:'normal'}));
  const p = makePage({search:'?mode=timeline',scenario});
  await p.flush(10);
  const s = p.state();
  p.getEl('roomMode').value = 'linked';
  p.click('btnStart');
  await p.advance(3700);
  eq(s.focus.events[0].id,4);
  eq(s.focus.room.events.map(e=>e.id).join(','),'2,3');
  assert(s.events[1].arrivedDuringSpeech);
  p.getEl('roleLocked').checked = true;
  p.getEl('newThemeTitle').value = '吃夜宵';
  p.getEl('newThemeMainline').value = '看观众投票';
  p.click('btnPrepareTheme');
  await p.advance(3300);
  eq(s.config.themeTitle, '吃夜宵');
  eq(s.focus.events[0].id,6);
  eq(s.focus.room.events.length,0);
  includes(p.getEl('focusCard').innerHTML,'转场保护');
  eq(s.events[4].status,'pending');
  await p.advance(3700);
  eq(s.focus.room.events.map(e=>e.id).join(','),'7');
  eq(p.call('roomSnapshot',{kind:'normal',events:[s.events[1]]}).events.length,0);
  p.call('resetSimulation');
  eq(s.roomThemeCut,null);
});

test('real dispatch uses the same D theme boundary without posting local reasons', async () => {
  const backend = makeRealBackend();
  const p = makePage({fetch:backend.fetch});
  await enterRealMode(p);
  const s = p.state();
  p.getEl('roomMode').value = 'linked';
  s.clock = 8;
  s.pendingTheme = {title:'夜宵',mainline:'投票',duration:5};
  s.events = [
    {id:1,t:6,speaker:'路人',text:'@小七 座位在前排',kind:'normal',status:'pending'},
    {id:2,t:7,speaker:'小七',text:'那我投什么？',kind:'normal',status:'pending'}
  ];
  await p.call('generateRealReply',p.call('selectFocus'));
  const sent = backend.state.turnCalls.at(-1).focus;
  eq(sent.theme_transition.to,'夜宵');
  eq(sent.room.mode,'linked');
  eq(sent.room.events.length,0);
  assert(!('blocked' in sent.room) && !('reasons' in sent.room));
  eq(s.events[0].status,'pending');
});

test('clues retain a correction and another viewer’s suggestion, skipping stale or redundant evidence', () => {
  const p = makePage({});
  const s = p.state();
  s.clock = 20;
  p.getEl('roomMode').value = 'clues';
  const f = {kind:'normal',events:[{id:20,speaker:'小王',text:'年会的主持稿要重写吗？'}]};
  s.events = [
    ['小王','年会定在周五'], ['阿杰','年会可以改成线上'],
    ['小王','更正，年会是下周三'], ['阿杰','年会可以改成线上！'],
    ['小王','哈哈哈哈'], ['我','别忘了点歌']
  ].map(([speaker,text],i) => ({id:i+1,t:10+i,speaker,text,kind:'normal',status:'pending'}));
  const chosen = () => p.call('roomSnapshot', f).events.map(e => e.id).join(',');
  eq(chosen(),'3,4');
  s.events[2].status = 'failed';
  s.events[0].status = 'selected';
  eq(chosen(),'4');
  s.events[3].status = 'scheduled';
  s.events[1].t = 5;
  eq(chosen(),'');
  s.events[1].t = 21;
  eq(chosen(),'');
  for (const kind of ['voice','idle_topic','opening','closing'])
    eq(p.call('roomSnapshot', {kind, events:[]}), undefined);
  p.call('resetSimulation');
  eq(chosen(),'');
});

test('clues may abstain on a topic switch or anonymous nickname; corrections respect event order', () => {
  const p = makePage({});
  const s = p.state();
  s.clock = 10;
  p.getEl('roomMode').value = 'clues';
  const make = (id,speaker,text) => ({id,t:10,speaker,text,status:'pending',kind:'normal'});
  const choose = e => p.call('roomSnapshot',{kind:'normal',events:[e]}).events.map(x=>x.id).join(',');
  s.events = [make(1,'甜豆','猫咪满月啦'), make(2,'观众','我上周刚入职'), make(3,'路人','明天有雨')];
  eq(choose(make(4,'甜豆','明天用哪台电脑？')),'');
  eq(choose(make(4,'观众','那我该怎么办？')),'');
  s.events = [make(1,'甜豆','更正，比赛在东门'), make(3,'甜豆','更正，比赛在南门')];
  eq(choose(make(2,'甜豆','更正，比赛在西门')),'3');
  const earliest = make(1,'甜豆','进场用纸质票');
  s.events = [earliest,...Array.from({length:60},(_,i)=>make(i+2,'路人','哈哈'))];
  eq(choose(make(65,'甜豆','那我还能进场吗？')),'');
  s.events.pop();
  eq(choose(make(65,'甜豆','那我还能进场吗？')),'1');
});

for (const mode of ['clues','linked']) test(mode + ' references reach the turn request but retain their place in line', async () => {
  const backend = makeRealBackend();
  const p = makePage({fetch: backend.fetch});
  await enterRealMode(p);
  p.getEl('roomMode').value = mode;
  const s = p.state();
  s.events = [
    {id:1, kind:'normal', speaker:'路人', text:'@小林 <b>试试另一个出口</b>', t:0, status:'pending'},
    {id:2, kind:'paid', speaker:'小林', text:'我该往哪走', t:0, amount:30, status:'pending'}
  ];
  await p.call('generateRealReply', p.call('selectFocus'));
  const sent = backend.state.turnCalls.at(-1).focus;
  eq(sent.room.mode, mode);
  assert(!('reasons' in sent.room));
  eq(sent.room.events[0].id, 1);
  eq(sent.events.length, 1);
  includes(p.getEl('focusCard').innerHTML, '&lt;b&gt;试试');
  eq(s.events[0].status, 'pending');
  eq(p.call('selectFocus').events[0].id, 1);
});

test('audience context is a bounded read-only snapshot, independent of the selected focus', async () => {
  const p = makePage({});
  const s = p.state();
  const event = (id, t, status = 'pending', kind = 'normal') =>
    ({id, t, kind, status, speaker: '来客', text: '消息' + id, amount: 888});
  s.clock = 18;
  s.events = [event(1, 3), event(2, 17), event(3, 18), event(4, 19),
    event(5, 16, 'scheduled'), event(6, 15, 'selected', 'voice'), event(7, 4, 'failed'),
    event(8, 17, 'ignored'), event(9, 10, 'selected', 'paid')];
  const f = {kind:'merged', events:s.events.slice(1,3)};
  eq(p.call('roomSnapshot', f).mode, 'focus');
  p.getEl('roomMode').value = 'window';
  const before = JSON.stringify(s.events);
  const snap = p.call('roomSnapshot', f);
  eq(JSON.stringify(s.events), before);
  eq(snap.events.map(e => e.id).join(','), '7,9');
  assert(!JSON.stringify(snap).includes('amount'), 'no amount');
  for (const kind of ['voice','idle_topic','opening','closing'])
    eq(p.call('roomSnapshot', {kind, events:[]}), undefined);
  s.events = Array.from({length: 70}, (_,i) => event(80-i, 17));
  const capped = p.call('roomSnapshot', f);
  eq(capped.total, 70);
  eq(capped.events.length, 60);
  eq(capped.events[0].id, 21);
  p.call('resetSimulation');
  eq(p.call('roomSnapshot', f).events.length, 0);
});

test('a paid primary sends late context separately and leaves it pending', async () => {
  const backend = makeRealBackend();
  const p = makePage({fetch: backend.fetch});
  await enterRealMode(p);
  p.getEl('roomMode').value = 'window';
  const s = p.state();
  s.events = [
    {id:1, kind:'normal', speaker:'店主', text:'<b>纸花</b>', t:0, status:'pending'},
    {id:2, kind:'paid', speaker:'来客', text:'试工', t:0, amount:30, status:'pending'}
  ];
  const f = p.call('selectFocus');
  await p.call('generateRealReply', f);
  const sent = backend.state.turnCalls.at(-1).focus;
  eq(sent.events.length, 1);
  eq(sent.events[0].id, 2);
  eq(sent.room.events[0].id, 1);
  eq(s.events[0].status, 'pending');
  includes(p.getEl('focusCard').innerHTML, '&lt;b&gt;纸花');
  eq(p.call('selectFocus').events[0].id, 1);
});

test('preview default ASR off, timeline preview regression, manual send/pause/resume/stop', async () => {
  // timeline preview
  const scenario = Array.from({ length: 7 }, (_, i) => ({
    t: i * 8, speaker: '测试观众', text: '测试问题 ' + i, kind: 'normal',
  }));
  let p = makePage({ search: '?mode=timeline&autostart=1&speed=20', scenario });
  await p.flush(10);
  assert(p.getEl('asrEnabled').checked === false, 'ASR checkbox default must be unchecked');
  assert(p.state().asrEnabled === false, 'state.asrEnabled default false');
  await p.advance(400);
  assert(p.state().mode === 'running' || p.state().mode === 'ended', 'preview should autostart');
  await p.advance(3200);
  const s = p.state();
  eq(s.mode, 'running', 'timeline preview should keep running (no 60s auto-end)');
  assert(s.clock > 60, 'clock should pass 60s without auto-ending, got ' + s.clock);
  assert(s.replies.length >= 5, 'timeline preview should produce mock replies, got ' + s.replies.length);
  assert(s.replies.every(r => !r.real), 'preview replies must be marked mock');
  assert(p.getEl('replyList').innerHTML.includes('测试观众：测试问题 0'), 'history keeps the original input');
  const merged = p.call('focusSource', { kind: 'merged', events: [
    { speaker: '甲', text: '今天聊什么？' }, { speaker: '乙', text: '我也想听' },
  ] });
  eq(merged, '甲：今天聊什么？\n乙：我也想听', 'merged reply attributes both inputs');
  eq(p.call('focusSource', { kind: 'closing', events: [] }), '下播告别', 'no invented viewer for closing');
  assert(p.fetchCallsFor('/api/vidu/start').length === 0 && p.fetchCallsFor('/api/vidu/stop').length === 0, 'preview must not call real start/stop');
  assert(!s.realMode, 'preview not realMode');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));

  // manual mode
  p = makePage({});
  await p.flush(10);
  p.click('btnStart');
  assert(p.state().mode === 'running', 'start running');
  await p.advance(600);
  p.getEl('manualText').value = '主播你好';
  p.click('btnManualSend');
  await p.advance(9000);
  assert(p.state().replies.length >= 1, 'manual send should produce a reply');
  assert(p.state().replies[p.state().replies.length - 1].text.length > 0, 'reply text present');
  p.click('btnPause');
  eq(p.state().mode, 'paused', 'paused');
  const clockPaused = p.state().clock;
  await p.advance(3000);
  eq(p.state().clock, clockPaused, 'paused clock frozen');
  p.click('btnResume');
  eq(p.state().mode, 'running', 'resumed');
  p.click('btnStop');
  await p.flush(8);
  eq(p.state().mode, 'ended', 'stopped');
  assert(p.fetchCallsFor('/api/vidu/stop').length === 0, 'preview stop no backend stop');
  assert(p.state().previewMode !== true, 'sanity');
  assert(p.errors.length === 0, 'no JS errors');
});

test('PTT default off, cancellation variants do not upload/inject, stale ASR response ignored, no normal turn while listening', async () => {
  const p = makePage({});
  await p.flush(10);
  p.click('btnStart');
  await p.advance(300);
  // ASR off: pointerdown must not call getUserMedia
  const evDown = { preventDefault() {} };
  p.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await p.flush(4);
  eq(p.media.getUserMediaCalls.length, 0, 'ASR default off must not request mic');
  assert(/默认关闭|请先勾选/.test(p.getEl('voiceMsg').textContent), 'ASR off message');
  // enable ASR
  p.setChecked('asrEnabled', true);
  assert(p.state().asrEnabled === true, 'ASR enabled after checkbox');
  // recording then ASR off cancels: no upload
  p.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await p.flush(8);
  eq(p.media.getUserMediaCalls.length, 1, 'mic requested once');
  eq(p.media.getUserMediaCalls[0].video, false, 'mic must explicitly video:false');
  eq(p.ptt().phase, 'recording', 'recording phase');
  eq(p.getEl('micLabel').textContent, '松开结束', 'mic indicates recording');
  p.setChecked('asrEnabled', false);
  await p.flush(4);
  eq(p.ptt().phase, 'idle', 'cancel PTT on ASR off');
  eq(p.getEl('micLabel').textContent, '按住说话', 'mic label resets after cancellation');
  p.emitWindowEvent('pointerup');
  await p.flush(4);
  eq(p.fetchCallsFor('/api/voice').length, 0, 'cancelled recording must not upload');
  // enable again; start recording, release -> upload in flight; stop simulation before response resolves -> old response ignored
  p.setChecked('asrEnabled', true);
  let resolveVoice;
  const voiceDeferred = new Promise(res => { resolveVoice = res; });
  const p2 = makePage({
    fetch: async (url, init) => {
      if (url === '/api/session') return { ok: true, status: 200, json: async () => ({ ok: true, active: false, state: 'idle', version: 'v' }) };
      if (url === '/api/voice') {
        await voiceDeferred;
        return { ok: true, status: 200, json: async () => ({ ok: true, text: '旧语音不应注入', bytes: 128, asr_total_s: 0.1 }) };
      }
      return { ok: true, status: 200, json: async () => ({ ok: true }) };
    },
  });
  await p2.flush(10);
  p2.click('btnStart');
  await p2.advance(300);
  p2.setChecked('asrEnabled', true);
  p2.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await p2.flush(8);
  await p2.advance(400);
  p2.emitWindowEvent('pointerup');
  await p2.flush(8);
  eq(p2.fetchCallsFor('/api/voice').length, 1, 'voice upload started on release');
  // stop simulation while response pending
  p2.click('btnStop');
  await p2.flush(4);
  resolveVoice();
  await p2.flush(12);
  assert(!p2.state().events.some(e => e.kind === 'voice' && String(e.text).includes('旧语音')), 'late ASR response must not inject voice after stop');
  assert(p2.state().logs.some(l => l.includes('已丢弃过期') || l.includes('已取消')), 'late response logged discard');
  // cancel on reset/mode switch/end: recording canceled
  for (const action of ['reset', 'mode']) {
    const p3 = makePage({});
    await p3.flush(10);
    p3.click('btnStart');
    await p3.advance(300);
    p3.setChecked('asrEnabled', true);
    p3.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
    await p3.flush(8);
    eq(p3.ptt().phase, 'recording', action + ' recording');
    if (action === 'reset') p3.click('btnReset'); else p3.click('modeTimeline');
    await p3.flush(10);
    p3.emitWindowEvent('pointerup');
    await p3.advance(200);
    eq(p3.fetchCallsFor('/api/voice').length, 0, action + ' must not upload cancelled recording');
    eq(p3.ptt().phase, 'idle', action + ' ptt idle');
  }
  // no normal turn dispatched while listening/transcribing (real mode)
  const backend = makeRealBackend({ voice: async () => ({ ok: true, status: 200, json: async () => ({ ok: true, text: '语音焦点', bytes: 128 }) }) });
  const rp = makePage({ fetch: backend.fetch });
  await rp.flush(10);
  await enterRealMode(rp);
  rp.click('btnStart');
  await rp.advance(200);
  rp.setChecked('asrEnabled', true);
  // pending normal danmaku while recording
  rp.call('injectDanmaku', { speaker: '甲', text: '普通弹幕', kind: 'normal', amount: 0 }, 'manual');
  rp.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await rp.flush(8);
  await rp.advance(1500);
  eq(backend.state.turnCalls.length, 0, 'no normal turn while recording');
  // pointerdown re-entry does not start second recording
  const recCount = rp.media.recorders.length;
  rp.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await rp.flush(4);
  eq(rp.media.recorders.length, recCount, 'PTT no re-entry');
  // release -> transcribing; hold voice response
  let resolveVoice2;
  const vd2 = new Promise(res => { resolveVoice2 = res; });
  rp.navigator.mediaDevices.getUserMedia = rp.navigator.mediaDevices.getUserMedia; // no-op
  // override fetch not possible on page; use separate page later
  rp.emitWindowEvent('pointerup');
  await rp.flush(6);
  // fetch default voice resolves immediately; for transcribing pause test we already checked recording; okay
  assert(rp.errors.length === 0, 'no JS errors: ' + rp.errors.join('\n'));
});

test('quiet live page keeps heartbeating past 90 seconds until manual stop', async () => {
  const backend = makeRealBackend();
  const p = makePage({ fetch: backend.fetch });
  await p.flush(12);
  assert(p.getEl('viduInfo').textContent.includes('不限时，请手动停止'), 'show manual stop before connecting');
  p.click('btnViduConnect');
  await p.advance(0);
  await p.flush(20);
  p.fireVideoPlaying();
  await p.advance(125000);
  assert(p.state().realMode, 'quiet room stays connected');
  assert(backend.state.heartbeatCalls >= 20, 'page heartbeats without viewer interactions');
  eq(backend.state.turnCalls.length, 0, 'no turns needed');
  eq(backend.state.stopCalls, 0, 'no automatic hangup');
  assert(p.getEl('viduInfo').textContent.includes('不限时（手动停止）'), 'no countdown');
  p.click('btnStop');
  await p.flush(20);
  eq(backend.state.stopCalls, 1, 'one manual stop');
  assert(!p.state().realMode, 'session detached');
  const limited = makePage({ fetch: makeRealBackend({ maxSeconds: 180 }).fetch });
  await limited.flush(12);
  assert(limited.getEl('viduInfo').textContent.includes('180 秒'), 'opt-in cap still visible');
});

test('real connect success, RTC audience only, bound turn, heartbeat, backend-ended cleanup, stop bound + beacon', async () => {
  const backend = makeRealBackend({});
  const p = makePage({ search: '?speed=20', fetch: backend.fetch });
  await p.flush(12);
  assert(p.state().serverVersion.startsWith('v0.1'), 'server version recorded');
  eq(p.state().asrEnabled, false, 'ASR default off in real page too');
  // connect
  p.click('btnViduConnect');
  await p.advance(0);
  await p.flush(20);
  assert(p.state().realMode, 'realMode true');
  eq(backend.state.startCalls, 1, 'start called once');
  const startBody = p.parseBody(p.fetchCallsFor('/api/vidu/start')[0]);
  assert(startBody.request_id && startBody.client_id, 'start carries request_id/client_id');
  eq(p.state().viduSessionId, backend.state.sessionId, 'session id stored');
  const eng = p.rtc();
  assert(eng, 'rtc engine created');
  assert(eng.calls.some(c => c[0] === 'setChannelProfile' && c[1] === 'interactive_live'), 'interactive_live role');
  assert(eng.calls.some(c => c[0] === 'setClientRole' && c[1] === 'live'), 'live audience role');
  eq(eng.publishedAudio, false, 'publishLocalAudioStream(false)');
  eq(eng.publishedVideo, false, 'publishLocalVideoStream(false)');
  eq(p.media.getUserMediaCalls.length, 0, 'real connect must not request camera/mic');
  eq(p.state().speed, 1, 'real mode forces 1x speed despite ?speed=20');
  // stop button must be enabled even before simulation starts
  eq(p.getEl('btnStop').disabled, false, 'top stop enabled when real connected but not started');
  // first frame
  p.fireVideoPlaying();
  eq(p.state().rtcStage, 'frame', 'first frame recorded');
  // heartbeat is bound and single-flight-ish; advance 5s
  await p.advance(5000);
  const hbs = p.fetchCallsFor('/api/vidu/heartbeat');
  assert(hbs.length >= 1, 'heartbeat sent');
  const hb = p.parseBody(hbs[hbs.length - 1]);
  eq(hb.session_id, backend.state.sessionId, 'heartbeat bound session');
  assert(hb.client_id, 'heartbeat carries client_id');
  // start simulation and send normal danmaku -> real turn payload bound
  p.click('btnStart');
  await p.advance(1050);
  const clock1 = p.state().clock;
  assert(clock1 < 2.5, 'real speed is 1x not 20x, got ' + clock1);
  p.call('injectDanmaku', { speaker: '甲', text: '真实弹幕', kind: 'normal', amount: 0 }, 'manual');
  await p.advance(110);
  assert(p.state().thinking || p.state().speaking, 'real turn started');
  eq(backend.state.turnCalls.length, 1, 'turn sent');
  const tbody = backend.state.turnCalls[0];
  eq(tbody.session_id, backend.state.sessionId, 'turn bound session');
  assert(tbody.turn_id && tbody.request_id && tbody.client_id, 'turn bound turn/request/client');
  await p.advance(50);
  assert(p.state().speaking && p.state().speaking.real, 'real speaking started after response');
  assert(p.state().replies.length === 1 && p.state().replies[0].real, 'reply recorded real');
  assert(p.getEl('focusCard').innerHTML.includes('甲：真实弹幕'), 'show which message is being answered');
  assert(p.getEl('replyList').innerHTML.includes('甲：真实弹幕'), 'real history keeps the matching input');
  // stop bound with session + target_request_id
  p.click('btnStop');
  await p.advance(0);
  await p.flush(20);
  const stops = p.fetchCallsFor('/api/vidu/stop');
  assert(stops.length === 1, 'stop called once');
  const sbody = p.parseBody(stops[0]);
  eq(sbody.session_id, backend.state.sessionId, 'stop bound session_id');
  eq(sbody.target_request_id, startBody.request_id, 'stop bound start request_id');
  assert(sbody.request_id, 'stop has own request_id');
  assert(!p.state().realMode && !p.state().verifyRequired, 'ended clears real/verify');
  assert(eng.calls.some(c => c[0] === 'leaveChannel') && eng.calls.some(c => c[0] === 'destroy'), 'RTC left/destroyed');
  // --- new page: beacon binding + backend-ended heartbeat cleanup + heartbeat failures ---
  const b2 = makeRealBackend({});
  const p2 = makePage({ fetch: b2.fetch });
  await p2.flush(10);
  await enterRealMode(p2);
  assert(p2.fetchCallsFor('/api/vidu/stop').length === 0, 'no stop yet');
  p2.emitWindowEvent('beforeunload');
  await p2.flush(4);
  eq(p2.beaconCalls.length, 1, 'beacon sent on unload');
  eq(p2.beaconCalls[0].url, '/api/vidu/stop', 'beacon url');
  const beaconText = await p2.bodyText(p2.beaconCalls[0]);
  const bbody = JSON.parse(beaconText);
  eq(bbody.session_id, b2.state.sessionId, 'beacon bound session');
  eq(bbody.target_request_id, b2.state.requestId, 'beacon bound start request');
  assert(p2.rtc().calls.some(c => c[0] === 'destroy'), 'unload left RTC');
  // backend ended discovered by heartbeat: must stop simulation timer and not produce mock replies
  let b3hb = 0;
  const b3 = makeRealBackend({ heartbeat: async (body, st) => {
    b3hb++;
    const ended = b3hb > 1;
    return { ok: true, status: 200, json: async () => ({ ok: true, active: !ended, state: ended ? 'ended' : 'active', status: ended ? 'ended' : 'on_live', verify_required: false, session_id: st.sessionId, stale: false }) };
  } });
  const p3 = makePage({ fetch: b3.fetch });
  await p3.flush(10);
  await enterRealMode(p3);
  p3.click('btnStart');
  await p3.advance(200);
  p3.call('injectDanmaku', { speaker: '甲', text: '不要变预演', kind: 'normal', amount: 0 }, 'manual');
  await p3.advance(5200);
  assert(!p3.state().realMode, 'real ended by heartbeat');
  assert(!p3.state().speaking && p3.state().replies.every(r => r.real), 'no mock reply after real backend end');
  const repliesAfter = p3.state().replies.length;
  await p3.advance(9000);
  eq(p3.state().replies.length, repliesAfter, 'simulation timer stopped after backend end');
  assert(p3.state().logs.some(l => l.includes('模拟已停止')), 'log explains no mock');
  // heartbeat failures -> disconnect unknown, verify required
  let hbFail = 0;
  const b4 = makeRealBackend({ heartbeat: async () => { hbFail++; throw new Error('local service unreachable'); } });
  const p4 = makePage({ fetch: b4.fetch });
  await p4.flush(10);
  await enterRealMode(p4);
  p4.click('btnStart');
  await p4.advance(200);
  await p4.advance(16000);
  await p4.flush(20);
  assert(!p4.state().realMode, 'heartbeat lost detaches local real state');
  assert(p4.state().verifyRequired, 'heartbeat lost marks verify required');
  eq(p4.state().mode, 'ended', 'heartbeat lost stops simulation');
  assert(p4.state().logs.some(l => l.includes('失联')), 'logs heartbeat lost');
  assert(p4.errors.length === 0, 'no JS errors: ' + p4.errors.join('\n'));
});

test('connect failure/missing RTC cleans by request_id; refresh restore does not create second start', async () => {
  // start response missing RTC
  let stopBodies = [];
  const b = makeRealBackend({
    start: async (body) => ({ ok: true, status: 200, json: async () => ({ ok: true, active: true, state: 'active', session_id: 's-miss', live_id: 'l-miss', request_id: body.request_id, managed_rtc: null, started_at: Date.now() / 1000 }) }),
    stop: async (body) => { stopBodies.push(body); return { ok: true, status: 200, json: async () => ({ ok: true, active: false, state: 'ended', status: 'ended', ended: true, verify_required: false, stale: false }) }; },
  });
  const p = makePage({ fetch: b.fetch });
  await p.flush(10);
  p.click('btnViduConnect');
  await p.advance(0);
  await p.flush(20);
  assert(!p.state().realMode, 'missing RTC must not enter realMode');
  assert(!p.state().viduConnecting, 'connecting cleared');
  const startBody = p.parseBody(p.fetchCallsFor('/api/vidu/start')[0]);
  eq(stopBodies.length, 1, 'cleanup stop called once');
  eq(stopBodies[0].target_request_id, startBody.request_id, 'cleanup bound to start request_id');
  eq(p.state().verifyRequired, false, 'cleanup ended clears verify');
  assert(p.alerts.length >= 1, 'alert shown');
  assert(p.rtc() === null || !p.rtc().calls.some(c => c[0] === 'joinChannel'), 'no RTC join after missing RTC');
  // start fetch rejects (response lost) -> cleanup by request_id
  let b2Stop = [];
  const b2 = makeRealBackend({
    start: async () => { throw new Error('network response lost'); },
    stop: async (body) => { b2Stop.push(body); return { ok: true, status: 200, json: async () => ({ ok: true, active: false, state: 'pending', status: 'unknown', ended: false, verify_required: true, stale: false }) }; },
  });
  const p2 = makePage({ fetch: b2.fetch });
  await p2.flush(10);
  p2.click('btnViduConnect');
  await p2.advance(0);
  await p2.flush(20);
  const startReq2 = p2.state().viduRequestId; // cleared after catch? check cleanup body instead
  eq(b2Stop.length, 1, 'lost response still cleans by request_id');
  const firstStart2 = p2.fetchCallsFor('/api/vidu/start')[0];
  assert(b2Stop[0].target_request_id, 'cleanup has target_request_id');
  eq(b2Stop[0].target_request_id, p2.parseBody(firstStart2).request_id, 'cleanup uses lost start request id');
  assert(p2.state().verifyRequired, 'unresolved cleanup marks verify required');
  assert(!p2.state().realMode, 'not real');
  // refresh with active backend session: restore via /api/session, never POST start
  let restoreStart = 0;
  const b3 = makeRealBackend({});
  b3.state.sessionId = 'sess-restore'; b3.state.requestId = 'req-restore'; b3.state.liveId = 'live-restore'; b3.state.sessionCalls = 0;
  b3.state.active = true;
  const p3 = makePage({ fetch: b3.fetch });
  await p3.flush(15);
  assert(p3.state().existingViduActive, 'existing active detected on load');
  eq(p3.getEl('btnViduConnect').textContent, '恢复观看（已有会话）', 'connect button label restore');
  p3.click('btnViduConnect');
  await p3.advance(0);
  await p3.flush(20);
  assert(p3.state().realMode, 'restored real mode');
  eq(p3.fetchCallsFor('/api/vidu/start').length, 0, 'restore must not create second session');
  assert(p3.getEl('btnStop').disabled === false, 'stop enabled when restored');
  // join RTC failure -> unified terminate bound to session
  const stCalls = [];
  const b4 = makeRealBackend({
    stop: async (body) => { stCalls.push(body); return { ok: true, status: 200, json: async () => ({ ok: true, active: false, state: 'ended', status: 'ended', ended: true, verify_required: false, stale: false }) }; },
  });
  const p4 = makePage({ fetch: b4.fetch, rtc: { join: () => Promise.reject(new Error('join failed')) } });
  await p4.flush(10);
  p4.click('btnViduConnect');
  await p4.advance(0);
  await p4.flush(25);
  eq(stCalls.length, 1, 'join failure cleanup stop');
  const sbody4 = stCalls[0];
  eq(sbody4.session_id, 'sess-1', 'join failure stop bound to current session_id');
  assert(p4.rtc().calls.some(c => c[0] === 'leaveChannel'), 'leave channel attempted');
  assert(!p4.state().realMode && !p4.state().viduSessionId, 'session cleared after join failure');
  // missing audience method -> fail cleanly + cleanup
  const stCalls2 = [];
  const b5 = makeRealBackend({
    stop: async (body) => { stCalls2.push(body); return { ok: true, status: 200, json: async () => ({ ok: true, active: false, state: 'ended', status: 'ended', ended: true, verify_required: false, stale: false }) }; },
  });
  const p5 = makePage({ fetch: b5.fetch, rtc: { missing: ['publishLocalVideoStream'] } });
  await p5.flush(10);
  p5.click('btnViduConnect');
  await p5.advance(0);
  await p5.flush(25);
  assert(!p5.state().realMode, 'missing publish method must fail connect');
  eq(stCalls2.length, 1, 'missing method cleanup stop bound');
  assert(p5.state().logs.some(l => l.includes('缺少纯观众必需方法')), 'missing method error logged');
  // 纯观众角色设置同步抛错 -> 失败并统一清理，不吞异常入房
  const stCalls3 = [];
  const b6 = makeRealBackend({
    stop: async (body) => { stCalls3.push(body); return { ok: true, status: 200, json: async () => ({ ok: true, active: false, state: 'ended', status: 'ended', ended: true, verify_required: false, stale: false }) }; },
  });
  const p6 = makePage({ fetch: b6.fetch, rtc: { roleError: 'setClientRole boom' } });
  await p6.flush(10);
  p6.click('btnViduConnect');
  await p6.advance(0);
  await p6.flush(25);
  assert(!p6.state().realMode, 'role error must fail connect');
  eq(stCalls3.length, 1, 'role error cleanup stop bound');
  assert(p6.state().logs.some(l => l.includes('设置纯观众角色失败')), 'role error logged');
  assert(!p6.rtc().calls.some(c => c[0] === 'joinChannel'), 'must not join channel after role failure');
  assert(p5.errors.length + p6.errors.length === 0, 'no JS errors: ' + p5.errors.concat(p6.errors).join('\n'));
});

test('RTC bye, first-frame timeout, video bind failure, pause interrupt + timeout, mode switch/reset unified cleanup', async () => {
  // bye
  const b1 = makeRealBackend({});
  const p1 = makePage({ fetch: b1.fetch });
  await p1.flush(10);
  await enterRealMode(p1);
  p1.fireVideoPlaying();
  p1.rtc().emit('bye', 1001);
  await p1.flush(20);
  assert(!p1.state().realMode, 'bye clears real');
  assert(p1.fetchCallsFor('/api/vidu/stop').length === 1, 'bye triggers bound stop');
  eq(p1.parseBody(p1.fetchCallsFor('/api/vidu/stop')[0]).session_id, 'sess-1', 'bye stop bound session');
  assert(p1.rtc().calls.some(c => c[0] === 'destroy'), 'bye destroys RTC');
  // first frame timeout
  const b2 = makeRealBackend({});
  const p2 = makePage({ fetch: b2.fetch });
  await p2.flush(10);
  await enterRealMode(p2, { fireFrame: false });
  p2.click('btnStart');
  await p2.advance(500);
  await p2.advance(12500);
  await p2.flush(15);
  assert(!p2.state().realMode, 'first frame timeout clears real');
  assert(p2.state().logs.some(l => l.includes('首帧超时')), 'first frame timeout logged');
  const stop2 = p2.fetchCallsFor('/api/vidu/stop');
  eq(stop2.length, 1, 'first frame timeout stops once');
  eq(p2.parseBody(stop2[0]).session_id, 'sess-1', 'first frame stop bound');
  assert(p2.state().mode === 'ended', 'first frame timeout stops simulation timer');
  const reps2 = p2.state().replies.length;
  await p2.advance(3000);
  eq(p2.state().replies.length, reps2, 'no mock replies after first frame timeout');
  eq(p2.fetchCallsFor('/api/vidu/stop').length, 1, 'no duplicate stop from cleared timer');
  // video bind failure
  const b3 = makeRealBackend({});
  const p3 = makePage({ fetch: b3.fetch, rtc: { missing: [] } });
  await p3.flush(10);
  await enterRealMode(p3);
  p3.rtc().behavior.missing = []; // keep methods
  p3.rtc().setRemoteViewConfig = () => { throw new Error('bind boom'); };
  p3.rtc().emit('videoSubscribeStateChanged', 'u1', 0, 3);
  await p3.flush(20);
  assert(p3.state().logs.some(l => l.includes('绑定数字人画面失败')), 'bind failure logged');
  assert(p3.fetchCallsFor('/api/vidu/stop').length >= 1, 'bind failure triggers unified terminate');
  assert(!p3.state().realMode, 'bind failure clears real');
  // pause: immediate interrupt + timeout cleanup
  const b4 = makeRealBackend({});
  const p4 = makePage({ fetch: b4.fetch });
  await p4.flush(10);
  await enterRealMode(p4);
  p4.click('btnStart');
  await p4.advance(300);
  p4.call('injectDanmaku', { speaker: '甲', text: '会说一句话', kind: 'normal', amount: 0 }, 'manual');
  await p4.advance(150);
  assert(p4.state().speaking && p4.state().speaking.real, 'real speaking before pause');
  p4.click('btnPause');
  await p4.flush(8);
  eq(p4.state().mode, 'paused', 'paused');
  assert(!p4.state().speaking && !p4.state().thinking, 'pause interrupts current turn locally');
  assert(b4.state.interruptCalls.length === 1, 'pause sends one interrupt');
  eq(b4.state.interruptCalls[0].session_id, 'sess-1', 'pause interrupt bound session');
  await p4.advance(19000);
  eq(p4.fetchCallsFor('/api/vidu/stop').length, 0, 'pause timeout not yet');
  await p4.advance(2600);
  await p4.flush(15);
  eq(p4.fetchCallsFor('/api/vidu/stop').length, 1, 'pause timeout stops session');
  eq(p4.parseBody(p4.fetchCallsFor('/api/vidu/stop')[0]).session_id, 'sess-1', 'pause timeout bound');
  assert(!p4.state().realMode, 'pause timeout clears real');
  // mode switch terminates real then resets; no mock during connecting/real
  const b5 = makeRealBackend({});
  const p5 = makePage({ fetch: b5.fetch });
  await p5.flush(10);
  await enterRealMode(p5);
  p5.click('btnStart');
  await p5.advance(300);
  p5.click('modeTimeline');
  await p5.advance(0);
  await p5.flush(20);
  assert(p5.fetchCallsFor('/api/vidu/stop').length === 1, 'mode switch triggers stop');
  assert(!p5.state().realMode, 'mode switch clears real');
  eq(p5.state().sendMode, 'timeline', 'mode switched');
  eq(p5.state().mode, 'idle', 'reset after switch');
  // reset click terminates real
  const b6 = makeRealBackend({});
  const p6 = makePage({ fetch: b6.fetch });
  await p6.flush(10);
  await enterRealMode(p6);
  p6.click('btnReset');
  await p6.advance(0);
  await p6.flush(20);
  assert(p6.fetchCallsFor('/api/vidu/stop').length === 1, 'reset triggers stop');
  assert(!p6.state().realMode, 'reset clears real');
  eq(p6.state().mode, 'idle', 'reset idle');
  // apply scenario button terminates real
  const b7 = makeRealBackend({});
  const p7 = makePage({ fetch: b7.fetch });
  await p7.flush(10);
  await enterRealMode(p7);
  p7.click('btnApplyScenario');
  await p7.advance(0);
  await p7.flush(20);
  assert(p7.fetchCallsFor('/api/vidu/stop').length === 1, 'apply scenario triggers stop');
  assert(!p7.state().realMode, 'apply scenario clears real');
  assert(p1.errors.length + p2.errors.length + p3.errors.length + p4.errors.length + p5.errors.length + p6.errors.length + p7.errors.length === 0, 'no JS errors');
});

test('PTT queue: pressing does not interrupt current real turn; voice waits and is answered after reply', async () => {
  let resolveOldTurn;
  const oldTurnDeferred = new Promise(res => { resolveOldTurn = res; });
  const turnRequests = [];
  const interruptRequests = [];
  const backend = makeRealBackend({
    turn: async (body) => {
      turnRequests.push(body);
      if (body.focus.kind === 'opening') return { ok: true, status: 200, json: async () => ({ ok: true, say: 'opening', action: 'none', emotion: 'happy', audio_duration_s: 0.1, session_id: body.session_id, turn_id: body.turn_id, request_id: body.request_id, status: 'playing' }) };
      if (turnRequests.filter(t => t.focus.kind === 'normal').length === 1 && turnRequests.every(t => t.focus.kind !== 'voice')) {
        await oldTurnDeferred;
        return { ok: true, status: 200, json: async () => ({ ok: true, say: '旧弹幕回复', action: 'wave', emotion: 'happy', audio_duration_s: 0.8, session_id: body.session_id, turn_id: body.turn_id, request_id: body.request_id, status: 'playing' }) };
      }
      return { ok: true, status: 200, json: async () => ({ ok: true, say: '语音轮回复', action: 'nod', emotion: 'happy', audio_duration_s: 0.5, session_id: body.session_id, turn_id: body.turn_id, request_id: body.request_id, status: 'playing' }) };
    },
    interrupt: async (body) => { interruptRequests.push(body); return { ok: true, status: 200, json: async () => ({ ok: true, interrupted: true, type7_sent: true, local_revoked: true, already_interrupted: false, session_id: body.session_id, target_turn_id: body.turn_id }) }; },
    voice: async () => ({ ok: true, status: 200, json: async () => ({ ok: true, text: '先等等，店里卖的是纸花', bytes: 128, asr_total_s: 0.1 }) }),
  });
  const p = makePage({ fetch: backend.fetch });
  await p.flush(10);
  await enterRealMode(p);
  p.click('btnStart');
  await p.advance(300);
  p.setChecked('asrEnabled', true);
  // opening turn may be in progress; advance until idle
  await p.advance(1000);
  // start a real normal turn blocked in backend
  p.call('injectDanmaku', { speaker: '甲', text: '旧弹幕', kind: 'normal', amount: 0 }, 'manual');
  await p.advance(150);
  eq(p.state().thinking, true, 'thinking old turn');
  const oldTurnId = p.state().currentTurnId;
  assert(oldTurnId, 'old turn id');
  // PTT pointerdown -> NO immediate interrupt, current turn continues, recorder starts
  p.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await p.flush(10);
  eq(interruptRequests.length, 0, 'PTT press does not interrupt current reply by default');
  assert(p.state().thinking, 'old thinking still active (not revoked)');
  eq(p.ptt().phase, 'recording', 'recording starts');
  // repeated pointerdown while recording: no new recorder
  const recs = p.media.recorders.length;
  p.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await p.flush(6);
  eq(p.media.recorders.length, recs, 'no second recorder');
  // old turn resolves while recording: it continues normally and becomes a real reply
  resolveOldTurn();
  await p.flush(12);
  assert(p.state().replies.some(r => r.text === '旧弹幕回复'), 'old reply completes normally');
  await p.advance(400);
  p.emitWindowEvent('pointerup');
  await p.flush(12);
  eq(p.fetchCallsFor('/api/voice').length, 1, 'voice uploaded once');
  eq(p.ptt().phase, 'idle', 'ptt idle after result');
  const voiceEvBefore = p.state().events.find(e => e.kind === 'voice');
  assert(voiceEvBefore, 'voice event queued');
  eq(voiceEvBefore.status, 'pending', 'voice waits while old reply is playing');
  // wait for old reply (0.8s audio) to finish; voice then becomes next focus
  await p.advance(1600);
  const voiceTurns = turnRequests.filter(t => t.focus.kind === 'voice');
  eq(voiceTurns.length, 1, 'voice turn sent after current reply');
  eq(voiceTurns[0].interrupt, true, 'voice turn carries interrupt flag for next turn');
  eq(interruptRequests.length, 0, 'no direct PTT interrupt request needed');
  await p.advance(200);
  assert(p.state().replies.some(r => r.text === '语音轮回复'), 'voice reply recorded');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
  p.click('btnStop');
  await p.advance(0);
  await p.flush(20);
});

test('failed focus tasks retained by event, not cleared by next focus; retry validates expiry/played/session; canceled not failure', async () => {
  let mode = 'fail';
  const turnReqs = [];
  const backend = makeRealBackend({
    turn: async (body) => {
      turnReqs.push(body);
      if (mode === 'fail') return { ok: false, status: 409, json: async () => ({ ok: false, error: 'DeepSeek failed (status 500)', status: 'llm_failed', code: 'llm_failed' }) };
      if (mode === 'cancel') return { ok: false, status: 409, json: async () => ({ ok: false, error: 'interrupted', status: 'canceled', interrupted: true, code: 'canceled' }) };
      return { ok: true, status: 200, json: async () => ({ ok: true, say: '重试成功', action: 'nod', emotion: 'happy', audio_duration_s: 1.0, session_id: body.session_id, turn_id: body.turn_id, request_id: body.request_id, status: 'playing' }) };
    },
  });
  const p = makePage({ fetch: backend.fetch });
  await p.flush(10);
  await enterRealMode(p);
  p.click('btnStart');
  await p.advance(300);
  // fail first focus
  p.call('injectDanmaku', { speaker: '甲', text: '会失败的焦点', kind: 'paid', amount: 50 }, 'manual');
  await p.advance(150);
  eq(turnReqs.length, 1, 'first turn sent');
  assert(p.state().failedTasks.length === 1, 'failed task retained');
  const failedKey = p.state().failedTasks[0].key;
  const failedEv = p.state().events.find(e => e.text === '会失败的焦点');
  eq(failedEv.status, 'failed', 'failed event status');
  assert(p.getEl('focusCard').innerHTML.includes('重试这条焦点'), 'failure card rendered');
  // cancel next turn not recorded as failure
  mode = 'cancel';
  p.call('injectDanmaku', { speaker: '乙', text: '会被取消', kind: 'normal', amount: 0 }, 'manual');
  await p.advance(150);
  eq(p.state().failedTasks.length, 1, 'canceled turn not added as failure');
  // next automatic focus succeeds; failed task is NOT cleared
  mode = 'ok';
  p.call('injectDanmaku', { speaker: '丙', text: '新的焦点', kind: 'normal', amount: 0 }, 'manual');
  await p.advance(200);
  assert(p.state().replies.some(r => r.text === '重试成功'), 'next focus succeeded');
  eq(p.state().failedTasks.length, 1, 'next focus must not clear failed task');
  eq(p.state().failedTasks[0].key, failedKey, 'failed key retained');
  // wait for speaking to end before retry; buffered queue would keep playing, clear pending to test manual retry path
  p.state().events.forEach(e => { if (e.status === 'pending') e.status = 'ignored'; });
  await p.advance(1500);
  const reqsBefore = turnReqs.length;
  p.call('retryRealFocus');
  await p.advance(200);
  eq(turnReqs.length, reqsBefore + 1, 'retry sends turn again');
  const retryBody = turnReqs[turnReqs.length - 1];
  assert(retryBody.focus.events.some(e => e.text === '会失败的焦点'), 'retry uses failed focus');
  eq(p.state().failedTasks.length, 0, 'success clears failed task');
  // expiration: fail a new normal focus, then expire TTL -> retry drops without turn
  mode = 'fail';
  await p.advance(1500);
  p.call('injectDanmaku', { speaker: '丁', text: '会过期', kind: 'normal', amount: 0 }, 'manual');
  await p.advance(150);
  eq(p.state().failedTasks.length, 1, 'new failed task');
  // set event t far in past to simulate expiry (clock-based TTL)
  const expEv = p.state().events.find(e => e.text === '会过期');
  expEv.t = p.state().clock - 1000;
  const reqs2 = turnReqs.length;
  p.call('retryRealFocus');
  await p.advance(150);
  assert(!turnReqs.slice(reqs2).some(r => (r.focus.events || []).some(e => e.text === '会过期')), 'expired failed focus must not retry');
  eq(p.state().failedTasks.length, 0, 'expired task removed');
  assert(p.state().logs.some(l => l.includes('已过期')), 'expiry logged');
  // canceled turn requeues paid: set mode cancel and paid focus
  mode = 'cancel';
  p.call('injectDanmaku', { speaker: '戊', text: '付费被取消', kind: 'paid', amount: 100 }, 'manual');
  await p.advance(150);
  const paidEv = p.state().events.find(e => e.text === '付费被取消');
  eq(paidEv.status, 'pending', 'canceled paid focus requeued pending');
  eq(p.state().failedTasks.length, 0, 'canceled paid not failure');
  // old session result reply ignored
  const reqs3 = turnReqs.length;
  // stop and mark a reply from old session manually via finishRealTurn? simpler: after disconnect, call finishRealTurn with old session id
  p.click('btnStop');
  await p.advance(0);
  await p.flush(15);
  const repliesBefore = p.state().replies.length;
  p.call('finishRealTurn', { kind: 'normal', reason: 'old', events: [{ id: 999999, speaker: 'x', text: 'old', kind: 'normal' }] }, { ok: true, say: '旧会话迟到', session_id: 'old-session', audio_duration_s: 1 }, p.state().turnToken);
  assert(!p.state().replies.some(r => r.text === '旧会话迟到'), 'stale session reply ignored');
  eq(p.state().replies.length, repliesBefore, 'no stale reply added');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('old page/session late responses and stale controls do not affect new session; ASR old response after switch ignored', async () => {
  const backend = makeRealBackend({
    start: async (body, st) => ({
      ok: true, status: 200, json: async () => ({
        ok: true, active: true, state: 'active', session_id: 'sess-' + (st.startCalls), live_id: 'live-' + st.startCalls,
        request_id: body.request_id, started_at: Date.now() / 1000, max_session_seconds: 90, generation: 0,
        managed_rtc: { provider: 'artc', channel_id: 'ch', user_id: 'u', token: 'tok' },
      }),
    }),
  });
  const p = makePage({ fetch: backend.fetch });
  await p.flush(10);
  await enterRealMode(p);
  p.click('btnStart');
  await p.advance(300);
  // stale interrupt response (after session changed) ignored
  let resolveOldInterrupt;
  const oldInt = new Promise(res => { resolveOldInterrupt = res; });
  const oldInterruptCalls = [];
  // use direct call path: queue interrupt with deferred? our backend resolved immediate; instead test old turn/voice cleanup on stop
  // old voice upload in flight then stop/end; response ignored
  p.setChecked('asrEnabled', true);
  p.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await p.flush(8);
  p.emitWindowEvent('pointerup');
  await p.flush(8);
  // stop session (real) while voice maybe resolved already; set up fresh page for deferred
  await p.advance(100);
  const b2 = makeRealBackend({});
  let resolveLateVoice;
  const lateVoice = new Promise(res => { resolveLateVoice = res; });
  const p2 = makePage({
    fetch: async (url, init) => {
      if (url === '/api/voice') { await lateVoice; return { ok: true, status: 200, json: async () => ({ ok: true, text: '旧会话语音', bytes: 128 }) }; }
      return b2.fetch(url, init);
    },
  });
  await p2.flush(10);
  await enterRealMode(p2);
  p2.click('btnStart');
  await p2.advance(300);
  p2.setChecked('asrEnabled', true);
  p2.getEl('btnVoice').dispatchEvent({ type: 'pointerdown', preventDefault() {} });
  await p2.flush(8);
  await p2.advance(400);
  p2.emitWindowEvent('pointerup');
  await p2.flush(8);
  eq(p2.fetchCallsFor('/api/voice').length, 1, 'voice in flight');
  // end/stop session before voice response arrives
  p2.click('btnStop');
  await p2.advance(0);
  await p2.flush(15);
  resolveLateVoice();
  await p2.flush(15);
  await p2.advance(300);
  assert(!p2.state().events.some(e => e.kind === 'voice' && String(e.text).includes('旧会话语音')), 'old session voice not injected');
  // stale heartbeat response from old session marked stale -> local detaches without harming verify semantics
  let b3hb = 0;
  const b3 = makeRealBackend({ heartbeat: async () => {
    b3hb++;
    const stale = b3hb > 1;
    return { ok: true, status: 200, json: async () => ({ ok: true, active: true, state: 'active', status: 'on_live', stale, lease_updated: !stale, session_id: stale ? 'other-session' : 'sess-1' }) };
  } });
  const p3 = makePage({ fetch: b3.fetch });
  await p3.flush(10);
  await enterRealMode(p3);
  await p3.advance(5200);
  assert(!p3.state().realMode, 'stale heartbeat detaches old page');
  assert(p3.fetchCallsFor('/api/vidu/stop').length === 0, 'stale heartbeat does not send stop that could hurt new session');
  assert(p3.errors.length + p2.errors.length + p3.errors.length === 0, 'no JS errors');
});

test('connect/intr interrupt failure reported accurately and local revoke still works', async () => {
  const backend = makeRealBackend({
    interrupt: async (body) => ({ ok: false, status: 200, json: async () => ({ ok: false, interrupted: true, local_revoked: true, type7_sent: false, already_interrupted: false, session_id: body.session_id, error: 'send failed' }) }),
  });
  const p = makePage({ fetch: backend.fetch });
  await p.flush(10);
  await enterRealMode(p);
  p.click('btnStart');
  await p.advance(300);
  p.call('injectDanmaku', { speaker: '甲', text: '播放中', kind: 'normal', amount: 0 }, 'manual');
  await p.advance(150);
  assert(p.state().speaking, 'speaking before interrupt');
  p.click('btnPause');
  await p.flush(10);
  assert(!p.state().speaking, 'local playback revoked even when type7 fails');
  assert(p.state().logs.some(l => l.includes('打断未确认 type 7')), 'failure reported accurately');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('accurate mode wording: no preview-only/close-guarantee claims in real state; pause/close/ended clarified', async () => {
  // 静态页面不再写死误导性预演/挂断保证
  for (const bad of [
    '本页只做本地预演', '未调用任何付费服务', '主播回复（预演）', '本页仅文字预演',
    '关闭页面会自动挂断', '真实模式将使用 DeepSeek 台词 + 语音合成 + Vidu 组件版（约 1 积分/秒，最长 90 秒自动挂断）；停止模拟会自动挂断',
  ]) {
    assert(!HTML.includes(bad), 'console.html still contains misleading text: ' + bad);
  }
  for (const good of ['暂停不等于断开', '关闭页面只会尽力发送挂断请求', '必须核对原 live_id 为 ended', '未确认会锁定新场']) {
    assert(HTML.includes(good), 'console.html missing clarification: ' + good);
  }
  const backend = makeRealBackend({});
  const p = makePage({ fetch: backend.fetch });
  await p.flush(10);
  await enterRealMode(p);
  assert(p.state().logs.some(l => l.includes('核对 ended')), 'real connect log mentions ended verification');
  p.click('btnStart');
  await p.advance(300);
  // 真实待机渲染与日志应提示仍计费/核对 ended，不再说本地预演不消耗额度
  const focusHtml = p.getEl('focusCard').innerHTML;
  assert(focusHtml.includes('真实会话待机') || focusHtml.includes('等待下一条合适弹幕'), 'real state header neutral');
  assert(!focusHtml.includes('仅本地文字预演，不调用 DeepSeek/Qwen TTS/Vidu、不消耗额度'), 'real idle must not claim no cost');
  assert(p.state().logs.some(l => l.includes('真实会话待机') || l.includes('真实 Vidu 会话仍按秒计费') || l.includes('待机')), 'idle log dynamic');
  p.click('btnPause');
  await p.flush(8);
  assert(p.state().logs.some(l => l.includes('暂停不等于断开') && l.includes('确认 ended')), 'pause log clarifies still billing + ended verification');
  const pausedHtml = p.getEl('focusCard').innerHTML;
  assert(pausedHtml.includes('真实会话仍按秒计费') && pausedHtml.includes('ended'), 'paused card clarifies billing/ended');
  // 预览模式才显示本地预演不消耗额度提示
  const pv = makePage({});
  await pv.flush(10);
  pv.click('btnStart');
  await pv.advance(300);
  assert(pv.getEl('focusCard').innerHTML.includes('本地预演') || pv.state().logs.some(l => l.includes('本地预演')), 'preview mode still labeled local preview');
  assert(pv.state().logs.some(l => l.includes('本地预演：未连接真实会话')), 'preview start log accurate');
  assert(pv.errors.length + p.errors.length === 0, 'no JS errors');
});

test('auto opening: real start sends one opening focus introducing theme/mainline; disabled by query param', async () => {
  const backend = makeRealBackend({});
  const p = makePage({ fetch: backend.fetch, autoOpening: true });
  await p.flush(10);
  await enterRealMode(p);
  eq(p.state().autoOpening, true, 'autoOpening default on for user page');
  p.click('btnStart');
  await p.advance(120);
  eq(backend.state.turnCalls.length, 1, 'opening turn sent once');
  const body = backend.state.turnCalls[0];
  eq(body.focus.kind, 'opening', 'opening focus kind');
  eq((body.focus.events || []).length, 0, 'opening has no fake danmaku');
  eq(body.session_id, backend.state.sessionId, 'opening bound to session');
  assert(body.turn_id && body.request_id, 'opening has turn/request ids');
  await p.advance(1500);
  eq(backend.state.turnCalls.length, 1, 'opening only sent once');
  assert(p.state().replies.some(r => r.kind === 'opening'), 'opening reply recorded');
  // opening should not break a subsequent real danmaku turn (after speaking ends)
  p.call('injectDanmaku', { speaker: '甲', text: '后续弹幕', kind: 'normal', amount: 0 }, 'manual');
  await p.advance(200);
  assert(backend.state.turnCalls.length >= 2, 'danmaku still produces a turn');
  assert(p.state().logs.some(l => l.includes('开场白')), 'opening logged');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n') + ', ' + errors.join('\n'));
});

test('preview start/stop then real connect can start live and retry opening', async () => {
  const backend = makeRealBackend({});
  const p = makePage({ fetch: backend.fetch, autoOpening: true });
  await p.flush(10);
  p.click('btnStart');
  await p.advance(300);
  eq(p.state().mode, 'running', 'local preview runs');
  assert(!p.state().realMode, 'preview has no real session');
  p.click('btnStop');
  await p.flush(10);
  eq(p.state().mode, 'ended', 'local preview stops');
  await enterRealMode(p);
  eq(p.state().mode, 'idle', 'fresh real session clears stale ended mode');
  p.click('btnStart');
  await p.advance(200);
  eq(p.state().mode, 'running', 'real start accepted after connect');
  eq(backend.state.turnCalls.length, 1, 'opening sent after connect and start');
  eq(backend.state.turnCalls[0].focus.kind, 'opening', 'opening focus');
  assert(!p.state().logs.some(l => l.includes('真实会话已结束')), 'no stale real-ended rejection');

  // 预演暂停中连接，点继续时也应补发开场，而不是一直等不到第一轮
  const backend2 = makeRealBackend({});
  const p2 = makePage({ fetch: backend2.fetch, autoOpening: true });
  await p2.flush(10);
  p2.click('btnStart');
  await p2.advance(200);
  p2.click('btnPause');
  await p2.flush(8);
  eq(p2.state().mode, 'paused', 'preview paused');
  await enterRealMode(p2);
  p2.click('btnResume');
  await p2.advance(200);
  eq(p2.state().mode, 'running', 'resumed real session');
  eq(backend2.state.turnCalls.length, 1, 'opening sent after resume');
  eq(backend2.state.turnCalls[0].focus.kind, 'opening', 'resume opening kind');
  assert(p.errors.length + p2.errors.length === 0, 'no JS errors: ' + p.errors.concat(p2.errors).join('\n'));
});

test('all el() ids exist in HTML (wire abort regression)', async () => {
  const ids = new Set([...HTML.matchAll(/\bid="([^"]+)"/g)].map(m => m[1]));
  const refs = [...INLINE_SCRIPT.matchAll(/el\('([^']+)'\)/g)].map(m => m[1]);
  const missing = [...new Set(refs.filter(id => !ids.has(id)))];
  eq(missing.length, 0, 'missing element ids referenced by el(): ' + missing.join(', '));
});

test('graceful ending: blocks new input, waits current reply, says closing, auto ends', async () => {
  const p = makePage({});
  await p.flush(10);
  p.click('btnStart');
  await p.advance(300);
  p.call('injectDanmaku', { speaker: '甲', text: '先把这句话说完', kind: 'normal', amount: 0 }, 'manual');
  await p.advance(150);
  assert(p.state().speaking, 'current reply playing');
  p.call('requestGracefulEnd');
  await p.flush(10);
  assert(p.state().gracefulEnd, 'graceful ending requested');
  // new input is blocked immediately
  p.call('injectDanmaku', { speaker: '乙', text: '结束后的新弹幕', kind: 'normal', amount: 0 }, 'manual');
  assert(!p.state().events.some(e => e.text === '结束后的新弹幕'), 'new danmaku blocked during graceful end');
  p.call('injectVoice', '结束后的新语音', 'stub', { queue: true });
  assert(!p.state().events.some(e => e.kind === 'voice'), 'new voice blocked during graceful end');
  // current reply still finishes first, then closing turn starts
  await p.advance(1000);
  assert(!p.state().replies.some(r => r.kind === 'closing'), 'closing waits for current reply');
  await p.advance(9000);
  assert(p.state().replies.some(r => r.kind === 'closing'), 'closing turn created');
  assert(p.state().endingCompleted === true, 'ending completed after closing');
  eq(p.state().mode, 'ended', 'simulation ended');
  assert(!p.state().gracefulEnd, 'graceful state cleared after finish');
  assert(p.state().logs.some(l => l.includes('不再接收新弹幕')), 'end logged input lock');
  // still no input after ended
  const count = p.state().events.length;
  p.call('injectDanmaku', { speaker: '丙', text: '结束后弹幕2', kind: 'normal', amount: 0 }, 'manual');
  eq(p.state().events.length, count, 'no events after ended');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('review: park dispatch diagnostics require opt-in for candidate quotes', async () => {
  const p=makePage({search:'?topic=park&mode=timeline'});
  await p.flush(12);
  p.getEl('roomMode').value='linked';
  p.click('btnStart');
  await p.advance(16900);
  const f=p.state().focus;
  const out=p.call('reviewWindow',f);
  eq(out.nearby,undefined);
  eq(out.picks.length,2);
  p.getEl('reviewRoom').checked=true;
  const rows=p.call('reviewWindow',f).nearby;
  eq(rows.length,out.total);
  eq(rows.some(x=>f.events.some(e=>e.id===x.id)),false);
  eq(rows.some(x=>'viewer_id' in x || 'amount' in x),false);
  eq(p.call('audiencePayload',f).room.events.length,2);
});

test('director: train changes at the first reply after 01:35, without resetting the trip', async () => {
  const p = makePage({search:'?topic=train&mode=timeline&speed=10'});
  await p.flush(12);
  const s = p.state(), original = s.config.themeTitle;
  p.click('btnStart');
  p.click('btnDirectTheme');
  eq(p.getEl('directSelect').value,'supper','suggest the follow-up show');
  p.getEl('directWhen').value = 'at';
  p.getEl('directAt').value = '01:95';
  p.click('btnSchedule');
  assert(!s.pendingTheme && p.getEl('directorError').textContent,'invalid seconds rejected');
  p.getEl('directAt').value = '01:35';
  p.click('btnSchedule');
  eq(s.pendingTheme.at,95,'seconds on program clock');
  await p.advance(8600);
  eq(s.config.themeTitle,original);
  eq(s.replies.length,7);
  includes(p.getEl('directorPlan').textContent,'01:35');
  p.click('btnPause');
  await p.advance(4000);
  eq(s.clock,86,'paused');
  p.click('btnResume');
  await p.advance(1000);
  eq(s.config.themeTitle,original,'no artificial turn at deadline');
  includes(p.getEl('directorPlan').textContent,'下一轮');
  await p.advance(700);
  eq(s.config.themeTitle,p.call('showInfo','supper').label);
  assert(!s.pendingTheme && s.roomThemeCut === 101);
  eq(s.replies.length,8);
  eq(s.events.length,14);
  includes(s.replies.at(-1).source,'豆花');
  await p.advance(6400);
  includes(p.getEl('directorCue').textContent,'阿左');
  assert(!JSON.stringify(s.config).includes('阿左'),'operator cues stay local');
  eq(p.errors.length,0);
});

test('director: a future switch keeps the current room visible; custom plans can be edited and cancelled', async () => {
  const p = makePage({search:'?topic=park&mode=timeline'});
  await p.flush(12);
  p.getEl('roomMode').value='linked';
  p.click('btnStart');
  p.click('btnDirectTheme');
  p.getEl('directTitle').value='下班后';
  p.getEl('directMainline').value='聊今天做过的傻事';
  p.getEl('directWhen').value='at';
  p.getEl('directAt').value='00:30';
  p.click('btnSchedule');
  await p.advance(16900);
  const s=p.state();
  eq(s.focus.room.events.length,2,'both clues still available');
  p.click('btnDirectTheme');
  eq(p.getEl('directTitle').value,'下班后');
  p.getEl('directAt').value='00:05';
  p.click('btnSchedule');
  eq(s.pendingTheme.at,30,'past time cannot overwrite plan');
  p.getEl('directAt').value='00:35';
  p.click('btnSchedule');
  eq(s.pendingTheme.at,35);
  p.click('btnDirectTheme');
  p.click('btnCancelPlan');
  assert(!s.pendingTheme);
  eq(p.getEl('directorPlan').textContent,'');
  eq(p.errors.length,0);
});

test('director: reminder does not end show; closing cancels the pending theme and keeps the current farewell', async () => {
  const p = makePage({search:'?topic=request'});
  await p.flush(12);
  const s=p.state(), current=s.config.themeTitle, farewell=s.config.farewell;
  p.click('btnStart');
  p.click('btnDirectEnd');
  p.getEl('remindAt').value='00:02';
  p.click('btnRemind');
  await p.advance(2500);
  eq(s.mode,'running');
  assert(!s.gracefulEnd && p.getEl('btnDirectEnd').classList.contains('due'));
  p.click('btnManualNext');
  await p.advance(200);
  p.click('btnDirectTheme');
  p.getEl('directSelect').value='birthday';
  p.click('btnSchedule');
  assert(s.pendingTheme && s.speaking);
  p.click('btnDirectEnd');
  assert(!s.gracefulEnd,'opening controls is safe');
  p.click('btnConfirmEnd');
  assert(s.gracefulEnd && !s.endReminder && !s.pendingTheme);
  await p.advance(10000);
  eq(s.mode,'ended');
  eq(s.config.themeTitle,current);
  eq(s.replies.filter(r=>r.kind==='closing').length,1);
  includes(s.replies.at(-1).text,farewell);
  p.click('btnStart');
  assert(!s.endReminder && !s.pendingTheme);
  eq(p.errors.length,0);
});

test('director: mocked connected dispatch passes a single transition, no coaching lines, and clears plans on disconnect', async () => {
  const backend=makeRealBackend();
  const p=makePage({fetch:backend.fetch,search:'?topic=train&autoopening=0'});
  await p.flush(12);
  await enterRealMode(p);
  p.click('btnStart');
  p.click('btnDirectTheme');
  p.click('btnSchedule');
  p.click('btnManualNext');
  await p.advance(500);
  const turn=backend.state.turnCalls[0];
  eq(turn.focus.theme_transition.to,p.call('showInfo','supper').label);
  eq(turn.config.themeTitle,turn.focus.theme_transition.to);
  eq(turn.focus.events[0].speaker,'阿左');
  assert(!JSON.stringify(turn).includes('继续发送原队列'));
  p.click('btnDirectEnd');
  p.getEl('remindAt').value='02:00';
  p.click('btnRemind');
  p.click('btnDirectTheme');
  p.getEl('directSelect').value='trip';
  p.click('btnSchedule');
  assert(p.state().endReminder && p.state().pendingTheme);
  p.click('btnViduLeave');
  await p.flush(25);
  assert(!p.state().endReminder && !p.state().pendingTheme);
  eq(p.errors.length,0);
});

test('show library: play every new timeline offline and keep the operator notes out of program settings', async () => {
  const p = makePage({search:'?mode=timeline&speed=20'});
  await p.flush(10);
  const keys = p.call('showKeys');
  const scripts = keys.filter(key => p.call('showInfo',key).rows);
  assert(scripts.length >= 13 && new Set(keys).size === keys.length, 'distinct new presets');
  assert(!p.call('showInfo','constructor'), 'untrusted topic key');
  for (const key of scripts) {
    const info = p.call('showInfo',key);
    const s = p.state();
    p.getEl('showSelect').value = key;
    p.click('btnShowLoad');
    await p.flush(10);
    eq(s.mode,'idle',key+' does not auto-start');
    eq(s.queue.length,info.rows.length,key+' queue size');
    eq(s.events.length,info.rows.length,key+' time slots');
    eq(s.config.themeTitle,info.label,key+' selected program');
    for (const field of ['mainline','queue','opening','transition','farewell','idleTopics']) {
      assert(info[field] && s.config[field] === info[field],key+' '+field);
    }
    assert(info.guide && !JSON.stringify(s.config).includes(info.guide), key+' operator-only hint');
    info.rows.forEach(([t,name,text,amount],i) => {
      const e = s.events[i];
      assert(e.t === t && e.speaker === name && e.text === text && e.amount === (amount || 0),key+' event '+i);
      eq(s.queue[i].text,text,key+' queue order');
    });
    const script = JSON.stringify(p.call('scenarioPlain'));
    p.click('btnStart');
    await p.advance((s.events.at(-1).t+12)*50);
    assert(s.events.every(e => e.status !== 'scheduled'),key+' all events arrived');
    assert(s.replies.length && s.replies.every(r => !r.real),key+' mock replies');
    eq(s.mode,'running',key+' end of list does not end show');
    eq(JSON.stringify(p.call('scenarioPlain')),script,key+' export stays intact');
    p.click('btnStop');
    await p.flush(8);
  }
  assert(!p.fetchCalls.some(c => c.method === 'POST'), 'no API writes');
  eq(p.errors.length,0,'no JS errors');
});

test('show library: replace only the comments and honor manual mode, persona and experiment controls', async () => {
  const p = makePage({search:'?topic=park'});
  await p.flush(12);
  const s = p.state();
  eq(s.config.themeTitle,p.call('showInfo','park').label,'topic URL');
  p.getEl('memoryMode').value = 'hybrid';
  p.getEl('roomMode').value = 'linked';
  p.getEl('cfgToneMode').value = 'mixed';
  p.setChecked('roleLocked',false);
  p.getEl('cfgPersonality').value = '周五电台主持人';
  await p.call('applyTopicPreset','band',{loadDanmaku:true});
  eq(s.config.personality,'周五电台主持人','keep custom persona');
  eq(s.config.toneMode,'mixed','keep tone');
  const before = JSON.stringify(s.config);
  p.getEl('showSelect').value = 'birthday';
  p.click('btnShowChat');
  await p.flush(8);
  eq(JSON.stringify(s.config),before,'comments only');
  eq(p.getEl('memoryMode').value,'hybrid','keep memory');
  eq(p.getEl('roomMode').value,'linked','keep room view');
  eq(s.events.length,0,'no injection before manual send');
  const first = p.call('showInfo','birthday').rows[0][2];
  p.click('btnStart');
  await p.advance(800);
  p.click('btnManualNext');
  eq(s.events[0].text,first,'send first replacement');
  eq(p.call('scenarioPlain')[0].text,first,'export full script');
  eq(p.errors.length,0);
});

test('show library: switch only on next response, retain active queue and protect real sessions', async () => {
  const p = makePage({});
  await p.flush(10);
  await p.call('applyTopicPreset','train',{loadDanmaku:true});
  const s = p.state(), queue = s.queue, title = s.config.themeTitle;
  for (const [name,value] of [['viduSessionId','existing'],['verifyRequired',true],['viduConnecting',true]]) {
    s[name] = value;
    eq(await p.call('applyTopicPreset','park',{loadDanmaku:true}),false,name);
    s[name] = null;
  }
  p.click('btnStart');
  await p.advance(900);
  p.click('btnManualNext');
  await p.advance(5000);
  p.click('btnPause');
  p.getEl('showSelect').value = 'supper';
  p.click('btnShowLoad');
  p.setChecked('roleLocked',false);
  p.click('btnShowNext');
  assert(!s.pendingTheme,'role must be locked');
  p.setChecked('roleLocked',true);
  p.click('btnShowNext');
  assert(s.pendingTheme && s.pendingTheme.showKey === 'supper','prepared');
  p.click('btnCancelTheme');
  assert(!s.pendingTheme,'cancel');
  p.click('btnShowNext');
  eq(s.config.themeTitle,title,'no early switch');
  eq(s.mode,'paused','no implicit reset');
  p.click('btnResume');
  p.click('btnManualNext');
  await p.advance(1200);
  eq(s.config.themeTitle,p.call('showInfo','supper').label,'new topic');
  eq(s.config.idleTopics,p.call('showInfo','supper').idleTopics,'fresh cues');
  assert(s.queue === queue && s.queueIndex === 2 && s.replies.length === 2,'live progress retained');
  eq(p.fetchCallsFor('/api/vidu/stop').length,0,'no disconnect');
  eq(p.errors.length,0);
});

test('show library: preserve custom scripts and drafts on cancellation', async () => {
  const p = makePage({confirm:()=>false});
  await p.flush(10);
  const editor = p.getEl('scenarioEditor');
  editor.value = JSON.stringify([{speaker:'团子',t:1,text:'来晚了',viewer_id:'sample'}]);
  p.click('btnApplyScenario');
  await p.flush(10);
  const queue = p.state().queue;
  eq(p.call('scenarioPlain')[0].viewer_id,'sample','custom identity');
  eq(queue[0].text,'来晚了','custom queue');
  editor.value = '编辑中';
  eq(await p.call('applyTopicPreset','park',{loadDanmaku:true}),false,'cancelled');
  eq(editor.value,'编辑中','unsaved draft');
  assert(queue === p.state().queue && p.confirms.length === 1,'original queue');
});

test('topic presets load Christmas/wish/English themes and config', async () => {
  const p = makePage({});
  await p.flush(10);
  p.call('applyTopicPreset', 'wish');
  await p.flush(10);
  eq(p.state().config.themeTitle, '大家希望收到什么礼物', 'wish preset theme');
  assert(p.state().config.mainline.includes('礼物'), 'wish preset mainline');
  p.call('applyTopicPreset', 'english');
  await p.flush(10);
  eq(p.state().config.themeTitle, '大家平时怎么学英语', 'english preset theme');
  assert(p.state().config.opening.includes('英语'), 'english opening');
  p.call('applyTopicPreset', 'combined');
  await p.flush(10);
  eq(p.state().config.themeTitle, '圣诞节选礼物', 'combined starts from Christmas');
  assert(p.state().config.transition.includes('学英语'), 'combined has English transition');
  p.call('applyTopicPreset', 'christmas');
  await p.flush(10);
  eq(p.state().config.themeTitle, '圣诞节选礼物', 'christmas preset theme');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('idle self-topic: after 20s silence host starts topic and cycles directions', async () => {
  const p = makePage({});
  await p.flush(10);
  p.click('btnStart');
  await p.advance(300);
  assert(p.state().idleSince !== null, 'idle state entered');
  await p.advance(21000);
  const first = p.state().replies.filter(r => r.kind === 'idle_topic');
  assert(first.length === 1, 'first idle self-topic fired after 20s: ' + first.length);
  assert(first[0].reason.includes('冷场自启话题'), 'idle reason labelled');
  assert(first[0].text.includes('预演冷场自启'), 'preview idle reply');
  // finish speaking + wait another 20s -> second direction cycles
  await p.advance(25000);
  const idles = p.state().replies.filter(r => r.kind === 'idle_topic');
  assert(idles.length >= 2, 'second idle topic fired');
  assert(idles[0].text !== idles[1].text, 'idle topics cycle/do not repeat same direction');
  // new input breaks idle and resets cycle index
  p.call('injectDanmaku', { speaker: '甲', text: '我来了', kind: 'normal', amount: 0 }, 'manual');
  eq(p.state().idleTopicIndex, 0, 'new input resets idle topic cycle');
  assert(p.state().idleSince === null, 'new input clears idle timer');
  // disable auto topic -> no new idle even after 20s (let current speech finish first)
  await p.advance(9000);
  p.state().config.idleAutoTopic = false;
  const before = p.state().replies.filter(r => r.kind === 'idle_topic').length;
  await p.advance(25000);
  eq(p.state().replies.filter(r => r.kind === 'idle_topic').length, before, 'disabled idle auto topic does not fire');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('voice admin panel loads current voice, switches id and uploads clone', async () => {
  const calls = [];
  const current = {
    ok: true, voice_id: 'qwen-audio-3.1-tts-flash-annon', name: '小满', model: 'qwen-audio-3.1-tts-flash',
    source: 'clone', updated_at: '2026-12-25 01:00:00', default_voice_id: 'longanhuan_v3.1',
    target_model: 'qwen-audio-3.1-tts-flash',
    voices: [
      { voice_id: 'qwen-audio-3.1-tts-flash-annon', name: '小满', status: 'OK' },
      { voice_id: 'qwen-audio-3.1-tts-flash-other', name: '备用', status: 'OK' },
    ],
  };
  const fetch = async (url, init = {}) => {
    calls.push({ url, init });
    let data = { ok: true };
    if (url === '/api/tts/voice' && (!init.method || init.method === 'GET')) data = current;
    else if (url === '/api/tts/voice' && init.method === 'POST') {
      const body = JSON.parse(init.body);
      data = { ...current, voice_id: body.voice_id, name: body.name || '新名字', message: '已切换音色；下一轮 TTS 生效。' };
    } else if (url.startsWith('/api/tts/voice/clone')) {
      data = { ...current, voice_id: 'qwen-audio-3.1-tts-flash-cloned', name: '新角色', status: 'OK', activated: true, message: '克隆完成并已设为当前音色。' };
    }
    return { ok: true, status: 200, json: async () => data };
  };
  const p = makePage({ fetch });
  await p.flush(10);
  const data = await p.call('loadVoiceInfo');
  eq(data.voice_id, 'qwen-audio-3.1-tts-flash-annon', 'voice info loaded');
  eq(p.getEl('voiceCurrentId').textContent, 'qwen-audio-3.1-tts-flash-annon', 'current id shown');
  assert(p.getEl('voiceExistingSelect').value === 'qwen-audio-3.1-tts-flash-annon', 'select current');
  p.getEl('voiceExistingSelect').value = 'qwen-audio-3.1-tts-flash-other';
  p.getEl('voiceExistingSelect').onchange();
  eq(p.getEl('voiceIdInput').value, 'qwen-audio-3.1-tts-flash-other', 'select fills input');
  p.getEl('voiceNameInput').value = '备用音色';
  await p.call('applyVoiceFromPanel');
  assert(calls.some(c => c.url === '/api/tts/voice' && c.init.method === 'POST'), 'POST set voice');
  eq(p.getEl('voiceCurrentId').textContent, 'qwen-audio-3.1-tts-flash-other', 'current id updated');
  assert(p.state().logs.some(l => l.includes('已切换 TTS 音色')), 'switch logged');
  // clone upload (fake file object; no real network)
  p.getEl('voiceAudioFile').files = [{ name: 'ref.wav', size: 1024, type: 'audio/wav' }];
  p.getEl('voiceCloneName').value = '新角色';
  p.getEl('voiceClonePrefix').value = 'myvoice';
  await p.call('cloneVoiceFromPanel');
  const cloneCall = calls.find(c => c.url.startsWith('/api/tts/voice/clone'));
  assert(cloneCall, 'clone endpoint called');
  assert(cloneCall.url.includes('prefix=myvoice') && cloneCall.url.includes('voice_name='), 'clone query params');
  eq(p.getEl('voiceCurrentId').textContent, 'qwen-audio-3.1-tts-flash-cloned', 'clone activated id shown');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('voice and gesture panels share timing without overwriting the chosen Qwen mode', async () => {
  const backend = makeRealBackend();
  const p = makePage({fetch:backend.fetch});
  await enterRealMode(p);
  const voice = p.getEl('voiceActionTiming'), gesture = p.getEl('cfgActionTiming');
  const tone = p.getEl('cfgToneMode');
  eq(voice.value, 'lead');
  gesture.value = 'after_pcm';
  gesture.onchange();
  eq(voice.value, 'after_pcm');
  voice.value = 'with_pcm';
  voice.onchange();
  eq(gesture.value, 'with_pcm');
  for (const mode of ['instruction','tag','tag_laugh','off','mixed']) {
    tone.value = mode;
    tone.onchange();
    p.click('btnSaveConfig');
    p.call('fillEditors');
    eq(tone.value, mode);
    eq(voice.value, 'with_pcm');
    eq(p.call('readConfigFromUI').actionTiming, 'with_pcm');
  }
  assert(p.getEl('toneModeHint').textContent.includes('共情'));
  p.state().events = [{id:1,t:0,speaker:'青',text:'挥挥手',kind:'normal',status:'pending'}];
  await p.call('generateRealReply',p.call('selectFocus'));
  const cfg = backend.state.turnCalls.at(-1).config;
  eq(cfg.toneMode,'mixed');
  eq(cfg.actionTiming,'with_pcm');
  p.click('btnResetConfig');
  eq(voice.value,'lead');
  eq(tone.value,'off');
});

test('expression trial keeps saved voice settings and room capture untouched', async () => {
  const backend = makeRealBackend();
  const p = makePage({fetch:backend.fetch, search:'?topic=train&mode=timeline&trial=expression'});
  await p.flush(12);
  eq(p.getEl('roomMode').value,'linked');
  eq(p.getEl('memoryMode').value,'rules');
  eq(p.getEl('naturalChat').checked,true);
  eq(!!p.getEl('reviewRoom').checked,false);
  eq(backend.state.startCalls,0);
  await enterRealMode(p);
  eq(p.getEl('naturalChat').disabled,true);
  eq(backend.state.showConfig.naturalChat,true);
  eq(backend.state.showConfig.toneMode,'mixed');
  p.state().events = [{id:1,t:0,speaker:'青',text:'我到站了',kind:'normal',status:'pending'}];
  await p.call('generateRealReply',p.call('selectFocus'));
  const cfg = backend.state.turnCalls.at(-1).config;
  eq(cfg.toneMode,'mixed');
  eq(cfg.naturalChat,true);
  eq(p.state().config.toneMode,'off');
  await p.call('disconnectVidu');
  eq(p.getEl('naturalChat').checked,false);
  eq(p.call('deliveryConfig',p.state().config).toneMode,'off');
});

test('Qwen tone planning stays independent of voice selection and public reply', async () => {
  const backend = makeRealBackend({turn: body => ({ok:true, status:200, json: async () => ({
    ok:true, session_id:body.session_id, turn_id:body.turn_id, request_id:body.request_id,
    status:'playing', say:'你怎么也来了？', audio_duration_s:1,
    tone_plan:[{mode:'tag',tone:'playful',laugh:true},{mode:'off',reason:'refusal'}],
  })})});
  const p = makePage({fetch:backend.fetch});
  await enterRealMode(p);
  const s = p.state();
  eq(p.call('readConfigFromUI').toneMode,'off');
  p.getEl('cfgToneMode').value = 'tag_laugh';
  p.click('btnSaveConfig');
  p.call('fillEditors');
  eq(p.getEl('cfgToneMode').value, 'tag_laugh');
  p.getEl('voiceProvider').value = 'volcengine';
  p.call('updateVoiceProviderUI');
  eq(p.getEl('qwenToneBox').style.display, 'none');
  p.getEl('voiceProvider').value = 'qwen';
  p.call('updateVoiceProviderUI');
  eq(p.getEl('qwenToneBox').style.display, '');
  s.events = [{id:1,t:0,speaker:'青',text:'我也在现场',kind:'normal',status:'pending'}];
  await p.call('generateRealReply',p.call('selectFocus'));
  const cfg = backend.state.turnCalls.at(-1).config;
  eq(cfg.toneMode,'tag_laugh');
  eq(cfg.twoPartActions,false);
  eq(s.replies.at(-1).text,'你怎么也来了？');
  assert(s.logs.some(l => l.includes('首句轻笑') && l.includes('拒绝或撤回')));
  p.getEl('cfgToneMode').value = 'arbitrary';
  eq(p.call('readConfigFromUI').toneMode,'off');
});

test('reply timing and return are independent and the log uses the matching playback result', async () => {
  const backend = makeRealBackend();
  const p = makePage({fetch:backend.fetch});
  await enterRealMode(p);
  const s = p.state();
  eq(p.call('readConfigFromUI').actionTiming, 'lead');
  eq(p.call('readConfigFromUI').actionReturn, false);
  p.getEl('cfgActionTiming').value = 'after_pcm';
  eq(p.call('readConfigFromUI').actionReturn, false);
  p.getEl('cfgActionReturn').checked = true;
  p.click('btnSaveConfig');
  s.events = [{id:1,t:0,speaker:'青',text:'挥个手',kind:'normal',status:'pending'}];
  await p.call('generateRealReply', p.call('selectFocus'));
  const cfg = backend.state.turnCalls.at(-1).config;
  eq(cfg.actionTiming, 'after_pcm');
  eq(cfg.actionReturn, true);
  const last = {status:'sent', action_report:{status:'sent',offset_ms:181}};
  p.call('finishRealPlaybackFromBackend','old', last);
  assert(!s.logs.some(l => l.includes('+181 ms')));
  p.call('finishRealPlaybackFromBackend',s.speaking.turnId, last);
  assert(s.logs.some(l => l.includes('指令已发送') && l.includes('+181 ms')));
});

test('two-part opt-in is independent and reports skipped second gestures', async () => {
  const backend = makeRealBackend();
  const p = makePage({fetch:backend.fetch});
  await enterRealMode(p);
  const s = p.state();
  eq(p.call('readConfigFromUI').twoPartActions, false);
  p.getEl('cfgTwoPartActions').checked = true;
  p.click('btnSaveConfig');
  s.events = [{id:1,t:0,speaker:'青',text:'先挥手再比心',kind:'normal',status:'pending'}];
  await p.call('generateRealReply', p.call('selectFocus'));
  const cfg = backend.state.turnCalls.at(-1).config;
  eq(cfg.twoPartActions, true);
  eq(cfg.actionReturn, false);
  eq(cfg.actionTiming, 'lead');
  const second = {status:'skipped',reason:'first_audio_short'};
  p.call('finishRealPlaybackFromBackend', s.speaking.turnId, {status:'sent',action_report:{status:'sent',second}});
  assert(s.logs.some(l => l.includes('第1段') && l.includes('指令已发送')));
  assert(s.logs.some(l => l.includes('第2段') && l.includes('首段语音过短')));
});

test('save config shows feedback and idle auto-topic obeys saved switch', async () => {
  const p = makePage({});
  await p.flush(10);
  p.click('btnOpenAdmin');
  p.getEl('cfgIdleAuto').checked = false;
  p.click('btnSaveConfig');
  await p.flush(10);
  eq(p.state().config.idleAutoTopic, false, 'idle auto saved off');
  assert(p.getEl('configMsg').textContent.includes('配置已保存'), 'save feedback visible');
  assert(p.getEl('btnSaveConfig').textContent.includes('已保存'), 'save button feedback');
  assert(p.state().logs.some(l => l.includes('已保存配置')), 'save logged');
  p.click('btnCloseAdmin');
  p.click('btnStart');
  await p.advance(300);
  await p.advance(45000);
  eq(p.state().replies.filter(r => r.kind === 'idle_topic').length, 0, 'no idle topic when saved off');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('emitter IA: ASR inside emitter, initial queue empty, preset peer loads queue', async () => {
  assert(!HTML.includes('id="btnBankToQueue"'), 'built-in 120 bank button removed');
  assert(!HTML.includes('id="btnQueueFile"'), 'external queue import removed from emitter');
  const inputTabsRegion = HTML.slice(HTML.indexOf('data-group="input">'), HTML.indexOf('<div id="pane-emitter"'));
  const inputTabs = [...inputTabsRegion.matchAll(/data-pane="([^"]+)"/g)].map(m => m[1]);
  eq(inputTabs.join(','), 'emitter,preset', 'input tabs are emitter + preset only');
  assert(HTML.includes('data-group="admin"') && HTML.includes('data-pane="voice"'), 'admin voice tab remains');
  assert(HTML.includes('① 语音输入 · 本地主人（最高优先级）'), 'ASR section inside emitter');
  assert(HTML.includes('导入外部 JSON'), 'external import in preset pane');
  const p = makePage({ scenario: [{ t: 0, speaker: '测试观众', text: '主持人好', kind: 'normal' }] });
  await p.flush(10);
  eq(p.state().queue.length, 0, 'initial emitter queue empty');
  assert(String(p.state().queueLabel).includes('未载入'), 'queue label starts unloaded');
  p.click('btnPresetLoadQueue');
  await p.flush(5);
  assert(p.state().queue.length > 0, 'preset loaded to emitter queue');
  assert(p.state().queueLabel.includes('来自预设弹幕列表'), 'queue source label');
  eq(p.state().sendMode, 'queue', 'still manual mode');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('idle clock ticks leave the audience list intact while edits, status and resets repaint', () => {
  const p=makePage({}), s=p.state(), list=p.getEl('eventList');
  let writes=0, html=list.innerHTML;
  Object.defineProperty(list,'innerHTML',{get:()=>html,set:v=>{writes++;html=v}});
  const item={id:1,t:1,status:'scheduled',text:'我上车了',speaker:'小雨',kind:'normal'};
  s.events=[item];
  p.call('renderEventList');
  const first=writes;
  item.status='pending';
  p.call('renderEventList');
  eq(writes,first+1);
  for(let i=0;i<25;i++)p.call('renderAll');
  eq(writes,first+1);
  item.status='ignored'; item.text='<已到站>'; item.source='manual';
  p.call('renderEventList');
  includes(html,'被忽略'); includes(html,'&lt;已到站&gt;'); includes(html,'手动');
  s.events=[];
  p.call('renderEventList');
  includes(html,'等待第一条弹幕');
});

test('viewer TCP preference is set before joining, optional and safe on older SDKs', async () => {
  for(const [enable,missing] of [[false,false],[true,false],[true,true]]){
    const p=makePage({fetch:makeRealBackend().fetch,rtc:{missing:missing?['setParameter']:[]}});
    p.setChecked('cfgViewerTcp',enable);
    p.click('btnSaveConfig');
    await enterRealMode(p);
    const calls=p.rtc().calls;
    const idx=calls.findIndex(c=>c[0]==='setParameter');
    eq(p.state().viewerTcpRequested,enable&&!missing);
    if(enable&&!missing){
      assert(idx>=0 && idx<calls.findIndex(c=>c[0]==='joinChannel'));
      eq(JSON.parse(calls[idx][1]).net.useTCP,true);
    }else eq(idx,-1);
    p.setChecked('cfgViewerTcp',!enable);
    p.click('btnSaveConfig');
    eq(p.state().viewerTcpRequested,enable&&!missing);
    eq(calls.filter(c=>c[0]==='joinChannel').length,1);
  }
});

test('visible viewer sends counters only, hidden sample is discarded', async () => {
  const p=makePage({fetch:makeRealBackend().fetch});
  await enterRealMode(p);
  const frames={count:42,gaps:1,last:p.sandbox.performance.now(),max:562,hidden:true};
  p.call('reportTurnFrames',{turnId:'old', frames},{});
  eq(p.fetchCallsFor('/api/vidu/viewer-frames').length,0);
  frames.hidden=false;
  p.call('reportTurnFrames',{turnId:'one',frames,reply:'不留原文'},{});
  const calls=p.fetchCallsFor('/api/vidu/viewer-frames');
  eq(calls.length,1);
  eq(JSON.parse(calls[0].body).max_ms,562);
  assert(!calls[0].body.includes('不留原文'));
});

test('real closing waits for receiver once, blocks new turns, and still allows emergency leave', async () => {
  for (const emergency of [false, true]) {
    const backend = makeRealBackend();
    const p = makePage({fetch:backend.fetch,search:'?autoopening=0'});
    await enterRealMode(p);
    p.click('btnStart');
    p.click('btnDirectEnd');
    p.click('btnConfirmEnd');
    await p.advance(300);
    const s = p.state();
    eq(s.speaking.kind,'closing');
    const id = s.speaking.turnId;
    p.call('finishRealPlaybackFromBackend', 'old', {status:'sent'});
    eq(s.gracefulEnd.phase,'closing');
    p.call('finishRealPlaybackFromBackend', id, {status:'sent'});
    eq(s.gracefulEnd.phase,'draining');
    await p.advance(3100);
    eq(backend.state.stopCalls,0);
    eq(backend.state.turnCalls.length,1);
    if (emergency) p.click('btnViduLeave');
    await p.advance(800);
    eq(backend.state.stopCalls,1);
    eq(s.realMode,false);
    eq(p.errors.length,0);
  }
});

test('fixed idle allows distant scheduled comments and yields to imminent ones', async () => {
  const p = makePage({fetch:makeRealBackend().fetch,search:'?mode=timeline&autoopening=0'});
  p.getEl('cfgIdlePolicy').value = 'fixed';
  p.click('btnSaveConfig');
  await enterRealMode(p);
  p.click('btnStart');
  const s = p.state();
  s.timelineEnabled = true;
  s.events = [{id:1,t:10,speaker:'小雨',text:'还有一站',kind:'normal',status:'scheduled'}];
  await p.advance(4600);
  eq(p.fetchCallsFor('/api/vidu/control/action').length,1);
  await p.advance(4600);
  eq(p.fetchCallsFor('/api/vidu/control/action').length,1);
  eq(p.errors.length,0);
});

test('close-up idle defaults to glance, lean and settle, including old saved configs', async () => {
  const p = makePage({fetch:makeRealBackend().fetch,config:{idleMicroInterval:3}});
  await enterRealMode(p);
  eq(p.getEl('cfgIdlePolicy').value,'staged');
  const actions = () => p.fetchCallsFor('/api/vidu/control/action').map(r=>p.parseBody(r).text);
  p.click('btnStart');
  await p.advance(700);
  eq(actions().length,0);
  await p.advance(500);
  eq(actions().length,1);
  assert(actions()[0].includes('偏头'));
  eq(p.state().idleActionShown,actions()[0]);
  await p.advance(4400);
  eq(actions().length,1);
  await p.advance(700);
  eq(actions().length,2);
  assert(actions()[1].includes('前倾'));
  await p.advance(5400);
  eq(actions().length,2);
  await p.advance(700);
  eq(actions().length,3);
  assert(actions()[2].includes('重新坐好'));
  eq(p.state().idleActionShown,actions()[2]);
  eq(p.errors.length,0);
});

test('staged idle yields during generation and speech, then restarts with a glance', async () => {
  const backend=makeRealBackend();
  let release;
  const gate=new Promise(resolve=>{release=resolve});
  const p=makePage({fetch:async (url,...rest)=>{
    if(url==='/api/turn') await gate;
    return backend.fetch(url,...rest);
  }});
  await enterRealMode(p);
  p.click('btnStart');
  const actions=()=>p.fetchCallsFor('/api/vidu/control/action').map(r=>p.parseBody(r).text);
  await p.advance(6400);
  eq(actions().length,2);
  p.call('injectDanmaku',{speaker:'阿左',text:'我妈往箱子里塞了三袋橘子'},'manual');
  await p.advance(6200);
  assert(p.state().thinking);
  eq(actions().length,2);
  release();
  await p.flush(15);
  const speaking=p.state().speaking;
  assert(speaking);
  await p.advance(500);
  eq(actions().length,2);
  p.call('finishRealPlaybackFromBackend',speaking.turnId,{status:'sent'});
  await p.advance(500);
  eq(actions().length,2);
  await p.advance(650);
  eq(actions().length,3);
  eq(actions()[2],actions()[0]);
  eq(p.errors.length,0);
});

test('staged idle skips a scheduled comment, and non-close-up profiles retain fixed timing', async () => {
  const p=makePage({fetch:makeRealBackend().fetch,search:'?mode=timeline'});
  await enterRealMode(p);
  p.click('btnStart');
  p.state().timelineEnabled=true;
  p.state().events=[{id:1,t:2.3,speaker:'小雨',text:'要到站了',kind:'normal',status:'scheduled'}];
  await p.advance(2200);
  eq(p.fetchCallsFor('/api/vidu/control/action').length,0);
  for(const profile of ['general_live','ecommerce_presenter']){
    const q=makePage({fetch:makeRealBackend().fetch,config:{gestureProfile:profile}});
    await enterRealMode(q);
    q.click('btnStart');
    await q.advance(3700);
    eq(q.fetchCallsFor('/api/vidu/control/action').length,0);
    await q.advance(700);
    const calls=q.fetchCallsFor('/api/vidu/control/action');
    eq(calls.length,1);
    assert(q.parseBody(calls[0]).text.includes('放松双肩'));
  }
});

test('motion coordination is opt-in at connection, labels idle requests and reports skips', async () => {
  const backend=makeRealBackend();
  const p=makePage({fetch:async (url,...args)=>url==='/api/vidu/control/action'
    ? {ok:true,json:async()=>({ok:true,sent:false,reason:'repeat'})} : backend.fetch(url,...args)});
  eq(p.getEl('cfgCoordinateMotions').checked,false);
  p.setChecked('cfgCoordinateMotions',true);
  p.click('btnSaveConfig');
  await enterRealMode(p);
  eq(backend.state.showConfig.coordinateMotions,true);
  p.click('btnStart');
  await p.advance(1300);
  const body=p.parseBody(p.fetchCallsFor('/api/vidu/control/action')[0]);
  eq(body.source,'idle');
  assert(Number.isInteger(body.created_ms));
  assert(p.state().logs.some(m=>m.includes('近期已有同类动作')));
  eq(p.state().idleActionShown,null);
  eq(p.errors.length,0);
});

test('real idle sends periodic type9 micro actions to avoid frozen frame', async () => {
  const backend = makeRealBackend({});
  const p = makePage({ fetch: backend.fetch });
  await p.flush(10);
  await enterRealMode(p);
  p.click('btnStart');
  await p.advance(300);
  assert(p.fetchCallsFor('/api/vidu/control/action').length === 0, 'no immediate micro action right after start');
  await p.advance(4300);
  const actions = p.fetchCallsFor('/api/vidu/control/action');
  assert(actions.length >= 1, 'idle micro action sent when idle');
  const body = JSON.parse(actions[0].body);
  assert(body.text && body.session_id, 'control action body has text + session_id');
  assert(p.state().logs.some(l => l.includes('真实待机微动作')), 'idle micro action logged');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('fixed idle interval can be saved and restored (default 4s)', async () => {
  const backend = makeRealBackend({});
  const p = makePage({ fetch: backend.fetch });
  await p.flush(10);
  eq(Number(p.state().config.idleMicroInterval), 4, 'default micro interval 4s');
  p.click('btnOpenAdmin');
  p.getEl('cfgIdlePolicy').value = 'fixed';
  p.getEl('cfgIdleMicroInterval').value = '3';
  p.click('btnSaveConfig');
  await p.flush(10);
  eq(Number(p.state().config.idleMicroInterval), 3, 'saved micro interval');
  const restored = makePage({config:JSON.parse(p.sandbox.localStorage.getItem('vidus3_public_config_v2'))});
  eq(restored.getEl('cfgIdlePolicy').value,'fixed');
  eq(Number(restored.getEl('cfgIdleMicroInterval').value),3);
  p.click('btnCloseAdmin');
  await enterRealMode(p);
  p.click('btnStart');
  await p.advance(300);
  const n1 = p.fetchCallsFor('/api/vidu/control/action').length;
  eq(n1, 0, 'first micro action waits for the configured interval');
  await p.advance(2500);
  eq(p.fetchCallsFor('/api/vidu/control/action').length,0);
  await p.advance(500);
  const n2 = p.fetchCallsFor('/api/vidu/control/action').length;
  assert(n2 > n1, 'next micro action fires after ~3s: ' + n1 + ' -> ' + n2);
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('memory log distinguishes skip reason, local source and background cost', async () => {
  const backend = makeRealBackend({
    turn: (body) => ({
      ok: true, status: 200, json: async () => ({
        ok: true, say: '没找到依据，我先确认一下。', action: 'none', emotion: 'neutral',
        song: false, song_available: false, song_requested: false, audio_duration_s: 0.2,
        session_id: body.session_id, turn_id: body.turn_id, request_id: body.request_id,
        status: 'playing', timings: { llm_s: 0.01, tts_s: 0.01, total_to_play_s: 0.02 },
        memory_report: { state: 'skip', sources: [], reason: 'voice_no_named', source: 'local_named' },
      }),
    }),
  });
  const p = makePage({ fetch: backend.fetch, autoOpening: false });
  await p.flush(10);
  await enterRealMode(p);
  p.click('btnStart');
  await p.advance(150);
  p.call('injectDanmaku', { speaker: '主人', text: '老周是干啥的', kind: 'voice', amount: 0 }, 'manual');
  await p.advance(150);
  await p.flush(12);
  const log = p.state().logs.find(l => l.includes('[本场记忆]')) || '';
  assert(log.includes('语音未点名或未匹配到本场观众'), 'reason shown: ' + log);
  assert(log.includes('本场点名规则'), 'source shown: ' + log);
  assert(log.includes('后台预取或向量账本仍可能产生费用'), 'skip does not imply zero background cost: ' + log);
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('admin panel moved to topbar modal; open/close works', async () => {
  const p = makePage({});
  await p.flush(10);
  const overlay = p.getEl('adminOverlay');
  assert(overlay.classList.contains('hidden'), 'admin modal initially hidden');
  p.click('btnOpenAdmin');
  assert(!overlay.classList.contains('hidden'), 'admin modal opens from topbar');
  assert(p.getEl('adminPanel').open === true, 'admin panel open when modal opens');
  p.click('btnCloseAdmin');
  assert(overlay.classList.contains('hidden'), 'admin modal closes');
  assert(p.errors.length === 0, 'no JS errors: ' + p.errors.join('\n'));
});

test('memory preview is opt-in, bounded, independent and never consumes a pending turn', async () => {
  const backend = makeRealBackend();
  const p = makePage({fetch:backend.fetch});
  await p.flush(10);
  p.getEl('memoryMode').value = 'hybrid';
  p.call('prepareMemory');
  eq(p.fetchCallsFor('/api/memory/prepare').length,0,'no preview offline');
  await enterRealMode(p);
  eq(p.parseBody(p.fetchCallsFor('/api/vidu/start')[0]).show_config.memoryMode,'hybrid','bound at connect');
  assert(p.getEl('memoryMode').disabled,'locked');
  const s=p.state();
  s.thinking=true;
  s.events=[];
  p.call('prepareMemory');
  s.clock+=0.1;
  s.events=Array.from({length:6},(_,i)=>({id:i,t:0,speaker:'路人',viewer_id:'id'+i,
    text:'上次那首歌叫什么'+i,status:'pending',kind:i===5?'voice':'normal'}));
  p.call('prepareMemory');
  p.call('prepareMemory');
  await p.flush(5);
  const calls=p.fetchCallsFor('/api/memory/prepare');
  eq(calls.length,1,'throttle');
  const body=p.parseBody(calls[0]);
  eq(body.texts.length,3,'bounded');
  assert(!JSON.stringify(body.texts).includes('路人') && !body.texts.some(s=>s.endsWith('5')),'omit identity and voice');
  assert(s.events.every(e=>e.status==='pending'),'no selection');
  eq(p.call('audiencePayload',{events:[s.events[0]]}).events[0].viewer_id,'id0','stable id on actual turn');
});

// ---------- 运行 ----------
if (process.argv[2] === '--room-replay' && !process.env.CONSOLE_TEST_NO_RUN) {
  console.log(JSON.stringify(replayAudienceViews(process.argv.includes('--relay')), null, 2));
} else if (!process.env.CONSOLE_TEST_NO_RUN) {
let failed = 0;
process.on('unhandledRejection', (e) => { failed++; console.error('UNHANDLED REJECTION:', e); });
for (const t of tests) {
  const beforeErr = errors.length;
  try {
    await t.fn();
    console.log(`ok - ${t.name}`);
  } catch (e) {
    failed++;
    console.error(`FAIL - ${t.name}`);
    console.error(e && e.stack ? e.stack : e);
  }
  if (errors.length > beforeErr) {
    failed++;
    console.error(`FAIL - ${t.name}: async collected errors:`);
    for (const e of errors.slice(beforeErr)) console.error(e);
  }
}
if (failed) {
  console.error(`\n${failed} frontend test failure(s)`);
  process.exit(1);
}
console.log(`\nAll ${tests.length} frontend test groups passed.`);
}
export { makePage, makeRealBackend, enterRealMode };
