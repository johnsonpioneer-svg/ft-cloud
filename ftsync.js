/* FT Cloud sync client. Local first: writes land in local storage at once, then go to Google when online. */
(function (root) {
'use strict';
var CAS = {goaledit: 1, plan: 1, note: 1};
function create(cfg) {
var F = cfg.fetch || root.fetch.bind(root), store = cfg.storage, NS = 'ftcloud:' + (cfg.ns || 'default') + ':';
var st = {cursor: 0, tv: '', out: [], rows: {}};
try { var raw = store.getItem(NS + 'state'); if (raw) st = Object.assign(st, JSON.parse(raw)); } catch (e) {}
var token = cfg.token || '', busy = false, stat = {retries: 0, lastErr: ''};
function keepLocal() { var o = {}; for (var k in st.rows) if (st.rows[k].local) o[k] = st.rows[k]; return o; }
function save() { try { store.setItem(NS + 'state', JSON.stringify(st)); } catch (e) {} }
function uid() { return 'o' + Date.now().toString(36) + Math.random().toString(36).slice(2, 10); }
function rk(owner, coll, key) { return owner + '|' + coll + '|' + key; }
async function call(body, tries) {
for (var n = 0; n <= (tries == null ? 1 : tries); n++) {
var ac = new AbortController(), tm = setTimeout(function () { ac.abort(); }, cfg.timeoutMs || 25000);
try {
var r = await F(cfg.url, {method: 'POST', headers: {'Content-Type': 'text/plain'}, body: JSON.stringify(body), signal: ac.signal});
var j = await r.json(); clearTimeout(tm);
if (j && typeof j.ok === 'boolean' && (j.v === undefined || body.op === 'ping')) return j;
stat.lastErr = 'wrong reply';
} catch (e) { clearTimeout(tm); stat.lastErr = String(e && e.message || e); }
stat.retries++;
}
return null;
}
var me = {
state: st, stat: stat,
setToken: function (t) { token = t; },
get: function (owner, coll, key) { var r = st.rows[rk(owner, coll, key)]; return r && !r.del ? r.data : undefined; },
list: function (owner, coll) { var o = []; for (var k in st.rows) { var r = st.rows[k]; if (!r.del && r.owner === owner && r.coll === coll) o.push(r); } return o; },
pending: function () { return st.out.length; },
put: function (owner, coll, key, data, del) {
var k = rk(owner, coll, key), cur = st.rows[k], op = {id: uid(), coll: coll, owner: owner, key: key};
if (del) op.del = true; else op.data = data;
if (CAS[coll]) op.base = cur ? cur.rev : 0;
st.out = st.out.filter(function (x) { return !(x.owner === owner && x.coll === coll && x.key === key && !CAS[coll] && !x.sent); }).concat([op]);
st.rows[k] = Object.assign({}, cur || {rev: 0}, {coll: coll, owner: owner, key: key, data: del ? null : data, del: !!del, local: true});
save(); return op.id;
},
sync: async function () {
if (busy) return {ok: false, err: 'busy'}; busy = true;
try {
var rounds = 0, total = {applied: 0, conflicts: [], denied: [], pulled: 0};
do {
var batch = st.out.slice(0, 200); batch.forEach(function (o) { o.sent = true; });
var res = await call({op: 'sync', token: token, ops: batch, since: st.cursor});
if (!res) { save(); return {ok: false, err: 'offline', pending: st.out.length}; }
if (!res.ok) { save(); return {ok: false, err: res.err, pending: st.out.length}; }
var byId = {}; (res.results || []).forEach(function (x) { byId[x.id] = x; });
var keep = [];
st.out.forEach(function (o) {
var x = byId[o.id];
if (!x) { if (batch.indexOf(o) >= 0) { delete o.sent; } keep.push(o); return; }
if (x.ok) { total.applied++; var k = rk(o.owner, o.coll, o.key); if (st.rows[k]) { st.rows[k].rev = x.rev; delete st.rows[k].local; } }
else if (x.err === 'conflict') { total.conflicts.push({op: o, server: x.server}); if (x.server) st.rows[rk(o.owner, o.coll, o.key)] = Object.assign({}, x.server); }
else total.denied.push({op: o, err: x.err});
});
st.out = keep;
if (res.reset) { st.rows = keepLocal(); }
if (st.tv && res.tv !== st.tv) {
var full = await call({op: 'sync', token: token, ops: [], since: 0});
if (full && full.ok) { res = full; st.rows = keepLocal(); }
}
st.tv = res.tv;
res.changes.forEach(function (c) { var k = rk(c.owner, c.coll, c.key), cur = st.rows[k]; if (cur && cur.local && cur.rev >= c.rev && !c.del) return; st.rows[k] = c; total.pulled++; });
st.cursor = res.cursor; save(); rounds++;
} while ((st.out.length || (res && res.more)) && rounds < 60 && (res && res.ok) && !(st.out.length && total.applied === 0 && total.conflicts.length === 0 && total.denied.length === 0));
if (cfg.onChange && total.pulled) cfg.onChange(total);
return Object.assign({ok: true, pending: st.out.length}, total);
} finally { busy = false; }
}
};
return me;
}
var API = {create: create};
if (typeof module !== 'undefined') module.exports = API; else root.FTSync = API;
})(typeof self !== 'undefined' ? self : this);
