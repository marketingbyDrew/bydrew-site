/* Storage, sign-in and files for the scheduler, on Supabase.
   The app only knows cloud.use('db' | 'assets' | 'downloads' | 'user') and cloud.file(id). */
(() => {
  const cfg = window.SCHEDULER || {}, ready = !!(cfg.url && cfg.key);
  const sb = ready ? supabase.createClient(cfg.url, cfg.key, { auth: { storageKey: 'bydrew-scheduler' } }) : null;
  const coll = p => p.slice(0, p.lastIndexOf('/')), idOf = p => p.slice(p.lastIndexOf('/') + 1);
  /* crypto.randomUUID is missing on plain http pages, which is how the iPad deck loads this */
  const uuid = () => crypto.randomUUID ? crypto.randomUUID() : '10000000-1000-4000-8000-100000000000'.replace(/[018]/g, c => (c ^ (crypto.getRandomValues(new Uint8Array(1))[0] & (15 >> (c / 4)))).toString(16));
  let me = null;
  const cache = new Map(), subs = new Map(); // collection -> Map(path -> data), collection -> Set(listener)
  const fail = e => { throw { code: /quota|exceed|limit/i.test(e.message || '') ? 'quota_exceeded' : 'unavailable', message: e.message || 'Could not reach your posts.' } };

  async function load(c) {
    const m = new Map();
    for (let from = 0; ; from += 1000) {
      const { data, error } = await sb.from('docs').select('path,data').eq('coll', c).order('path').range(from, from + 999);
      if (error) fail(error);
      data.forEach(r => m.set(r.path, r.data));
      if (data.length < 1000) break;
    }
    cache.set(c, m); return m;
  }
  const snap = (p, d, fresh = true) => ({ id: idOf(p), exists: d !== undefined, data: () => d, metadata: { fromCache: !fresh } });
  const view = (c, by, fresh) => {
    const docs = [...(cache.get(c) || new Map())].map(([p, d]) => snap(p, d, fresh));
    if (by) docs.sort((a, b) => (a.data()[by] ?? Infinity) - (b.data()[by] ?? Infinity));
    return { docs, size: docs.length, empty: !docs.length, metadata: { fromCache: !fresh } };
  };
  const emit = c => subs.get(c)?.forEach(s => s.next(view(c, s.by, true)));
  const put = (p, d) => { const m = cache.get(coll(p)); if (m) { d === undefined ? m.delete(p) : m.set(p, d); emit(coll(p)); } };

  let channel = null;
  /* Catch up on anything missed while asleep. Skips if you are mid-save, and only redraws when something changed. */
  let busy = 0, wrote = 0, seen = 0;
  const saving = async f => { busy++; try { return await f(); } finally { busy--; wrote = Date.now(); } };
  const refresh = () => {
    if (!me || busy || Date.now() - wrote < 1500) return; seen = Date.now();
    for (const c of subs.keys()) if (subs.get(c).size) {
      const old = cache.get(c), was = JSON.stringify([...(old || [])]), at = wrote;
      load(c).then(m => { if (busy || wrote !== at) { if (old) cache.set(c, old); return; } if (JSON.stringify([...m]) !== was) emit(c); }).catch(() => {});
    }
  };
  function listen() {
    if (channel) return;
    let was = false;
    channel = sb.channel('docs').on('postgres_changes', { event: '*', schema: 'public', table: 'docs' }, e => {
      const r = e.eventType === 'DELETE' ? e.old : e.new; if (!r?.path) return;
      if (e.eventType !== 'DELETE' && r.owner !== me.id) return;
      put(r.path, e.eventType === 'DELETE' ? undefined : r.data);
    }).subscribe(s => { if (s === 'SUBSCRIBED') { if (was) refresh(); was = true; } });
    addEventListener('online', refresh);
    document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
    addEventListener('focus', refresh); addEventListener('pageshow', refresh);
    addEventListener('pointerdown', () => { if (Date.now() - seen > 2e4) refresh(); }, { passive: true });
    setInterval(() => { if (!document.hidden) refresh(); }, 45e3);
  }

  const ref = p => ({
    id: idOf(p), path: p,
    async get() { const { data, error } = await sb.from('docs').select('data').eq('path', p).maybeSingle(); if (error) fail(error); return snap(p, data?.data); },
    set: d => saving(async () => { const { error } = await sb.from('docs').upsert({ path: p, coll: coll(p), data: d, updated_at: new Date().toISOString() }, { onConflict: 'owner,path' }); if (error) fail(error); put(p, d); }),
    update: d => saving(async () => {
      const { data, error } = await sb.rpc('merge_doc', { p, d }); if (error) fail(error);
      if (!data) throw { code: 'unavailable', message: 'That item is gone.' };
      const old = cache.get(coll(p))?.get(p); if (old) put(p, { ...old, ...d });
    }),
    delete: () => saving(async () => { const { error } = await sb.from('docs').delete().eq('path', p); if (error) fail(error); put(p, undefined); }),
  });
  const query = (c, by) => ({
    doc: id => ref(`${c}/${id || uuid()}`),
    async add(d) { const r = ref(`${c}/${uuid()}`); await r.set(d); return r; },
    orderBy: f => query(c, f),
    async get() { await load(c); return view(c, by, true); },
    onSnapshot(next, error) {
      const s = { next, by }; if (!subs.has(c)) subs.set(c, new Set()); subs.get(c).add(s); listen();
      const go = (n = 0) => load(c).then(() => { if (subs.get(c).has(s)) next(view(c, by, true)); }, e => { if (!subs.get(c).has(s)) return; n < 5 ? setTimeout(go, 1500 * 2 ** n, n + 1) : error?.(e); });
      go(); return () => subs.get(c).delete(s);
    },
  });

  const EXT = { 'image/jpeg': 'jpg', 'image/png': 'png', 'image/webp': 'webp', 'image/gif': 'gif', 'video/mp4': 'mp4', 'video/quicktime': 'mov', 'video/webm': 'webm' };
  /* Instagram only takes JPEG under 8 MB, so other photos are converted on the way up. */
  async function jpeg(f) {
    if (!/^image\/(jpeg|png|webp)$/.test(f.type) || (f.type === 'image/jpeg' && f.size < 8e6)) return f;
    try {
      const b = await createImageBitmap(f), k = f.size < 8e6 ? 1 : Math.min(1, 2160 / Math.max(b.width, b.height)), c = document.createElement('canvas');
      c.width = Math.round(b.width * k); c.height = Math.round(b.height * k);
      const x = c.getContext('2d'); x.fillStyle = '#fff'; x.fillRect(0, 0, c.width, c.height); x.drawImage(b, 0, 0, c.width, c.height);
      const o = await new Promise(d => c.toBlob(d, 'image/jpeg', .95)); return o ? new File([o], f.name.replace(/\.\w+$/, '') + '.jpg', { type: 'image/jpeg' }) : f;
    } catch { return f; }
  }
  const touch = matchMedia('(pointer:coarse)').matches;
  const API = {
    db: { doc: ref, collection: c => query(c) },
    assets: {
      async upload(f) {
        f = await jpeg(f);
        const x = EXT[f.type]; if (!x) throw { message: 'Use a JPG, PNG, GIF, WebP, MP4 or MOV file.' };
        const id = `${me.id}/${uuid()}.${x}`;
        const { error } = await sb.storage.from('media').upload(id, f, { contentType: f.type, cacheControl: '31536000' });
        if (error) throw { message: /size|large/i.test(error.message) ? `${f.name} is too big. The limit is 50 MB.` : 'That upload failed. Try again.' };
        return { id, url: cloud.file(id) };
      },
      async delete(id) { await sb.storage.from('media').remove([id]); },
    },
    downloads: {
      /* On a phone or iPad this opens the share sheet, so media can go straight to Photos. */
      async save({ filename, data }) {
        const type = /\.ics$/.test(filename) ? 'text/calendar' : data.type || 'application/octet-stream', blob = data instanceof Blob ? data : new Blob([data], { type });
        const file = new File([blob], filename, { type });
        if (touch && navigator.canShare?.({ files: [file] })) {
          try { await navigator.share({ files: [file] }); return { status: 'saved' }; }
          catch (e) { if (e.name === 'AbortError') throw { code: 'declined' }; }
        }
        const a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = filename; document.body.append(a); a.click(); a.remove();
        setTimeout(() => URL.revokeObjectURL(a.href), 6e4); return { status: 'saved' };
      },
    },
    user: { id: async () => me.id, profiles: async () => ({ [me.id]: { name: cfg.name || 'You' } }) },
  };

  const enter = () => new Promise(done => {
    const box = document.getElementById('gate'), form = box.querySelector('form'), msg = box.querySelector('.msg'), btn = form.querySelector('button');
    const say = t => { msg.textContent = t; msg.hidden = !t; };
    const open = s => { me = s.user; box.hidden = true; done(); };
    if (!ready) { box.hidden = false; form.hidden = true; say('Almost there. This page still needs its Supabase address.'); return; }
    form.onsubmit = async e => {
      e.preventDefault(); btn.disabled = true; say('');
      const { data, error } = await sb.auth.signInWithPassword({ email: form.email.value.trim(), password: form.password.value });
      btn.disabled = false; form.password.value = '';
      if (error) { box.classList.add('bad'); return say(/invalid/i.test(error.message) ? 'That email or password is wrong.' : 'Could not sign in. Check your connection.'); }
      open(data.session);
    };
    sb.auth.getSession().then(({ data }) => data.session ? open(data.session) : (box.hidden = false));
    sb.auth.onAuthStateChange(e => { if (e === 'SIGNED_OUT' && me) location.reload(); });
  });

  const cloud = window.cloud = {
    use: async n => API[n] || null,
    file: id => `${cfg.url}/storage/v1/object/public/media/${id}`,
    async ig(action, more) {
      const { data, error } = await sb.functions.invoke('instagram', { body: { action, ...more } });
      if (error) { const j = await error.context?.json?.().catch(() => null); throw { message: j?.error || 'Instagram is not set up yet.' }; }
      return data;
    },
    async insights(space) {
      const { data, error } = await sb.functions.invoke('insights', { body: { space } });
      if (error) { const j = await error.context?.json?.().catch(() => null); throw { message: j?.error || 'Instagram numbers are not set up yet.' }; }
      return data;
    },
    email: () => me?.email || '',
    async setPassword(now, next) {
      const a = await sb.auth.signInWithPassword({ email: me.email, password: now });
      if (a.error) throw { message: /invalid/i.test(a.error.message) ? 'That current password is wrong.' : 'Could not connect. Try again.' };
      const { error } = await sb.auth.updateUser({ password: next, current_password: now });
      if (error) throw { message: /different/i.test(error.message) ? 'Pick one you are not using now.' : /weak|short|least|pwned|leaked/i.test(error.message) ? 'Too easy to guess. Make it longer.' : 'That did not save. Try again.' };
      await sb.auth.signOut({ scope: 'others' }).catch(() => {});
    },
    signOut: () => sb.auth.signOut({ scope: 'local' }),
    enter,
  };
})();
