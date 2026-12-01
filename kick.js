// Chat da Kick pela conexão de tempo real do próprio site (Centrifugo), sem login.
// Fluxo (o mesmo do kick.com em dez/2026):
//   1. GET  kick.com/api/v2/channels/<slug>                       -> id do canal e do chatroom
//   2. POST web.kick.com/api/v1/realtime/channels/<id>/chat/connection -> URL do WebSocket
//   3. POST web.kick.com/api/v1/realtime/auth/connection          -> token de convidado (~45 min)
//   4. WebSocket: connect com o token, subscribe em chatrooms.<chatroomId>.v2
// Mensagens chegam como App\Events\ChatMessageEvent. O token é renovado antes de expirar.
const WebSocket = require('ws');
const crypto = require('crypto');

const API = 'https://web.kick.com/api';

const esc = (s) => String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

// "oi [emote:123:KEKW]" -> texto escapado + <img> do emote
function contentToHtml(content) {
  return String(content ?? '').split(/(\[emote:\d+:[^\]]*\])/g).map((parte) => {
    const m = parte.match(/^\[emote:(\d+):([^\]]*)\]$/);
    if (!m) return esc(parte);
    const nome = esc(m[2]);
    return `<img src="https://files.kick.com/emotes/${m[1]}/fullsize" alt="${nome}" title="${nome}" class="chat-emote">`;
  }).join('');
}

function slugFromUrl(url) {
  return String(url || '').trim().replace(/\/(chatroom|chat)?\/?$/, '').split('/').pop().split('?')[0].toLowerCase();
}

async function postJson(path, body) {
  const r = await fetch(API + path, { method: 'POST', headers: { 'Content-Type': 'application/json', Accept: 'application/json' }, body: JSON.stringify(body) });
  if (!r.ok) throw new Error(`${path}: HTTP ${r.status}`);
  return r.json();
}

// Inicia a leitura. onMessage recebe {author, message, avatar, timestamp, platform, rawId}.
// onFail é chamado depois de `maxFalhas` tentativas seguidas sem conseguir conectar.
// Retorna { destroy() } (mesma interface que o resto do app usa para parar um scraper).
function startKickChat(platformUrl, { onMessage, onFail, log = console.log, maxFalhas = 5 }) {
  const slug = slugFromUrl(platformUrl);
  let ws = null;
  let parado = false;
  let falhas = 0;
  let timerReconexao = null;
  let timerRefresh = null;
  let canal = null; // { id, chatroomId }

  const limparTimers = () => { clearTimeout(timerReconexao); clearTimeout(timerRefresh); };

  async function obterCanal() {
    const r = await fetch(`https://kick.com/api/v2/channels/${slug}`, { headers: { Accept: 'application/json' } });
    if (!r.ok) throw new Error(`canal ${slug}: HTTP ${r.status}`);
    const j = await r.json();
    if (!j?.id || !j?.chatroom?.id) throw new Error(`canal ${slug}: resposta sem id`);
    return { id: j.id, chatroomId: j.chatroom.id };
  }

  async function novoToken(clientId) {
    const j = await postJson('/v1/realtime/auth/connection', { client_id: clientId });
    if (!j?.data?.token) throw new Error('auth/connection sem token');
    return j.data.token;
  }

  function agendarReconexao() {
    if (parado) return;
    falhas += 1;
    if (falhas === maxFalhas && onFail) onFail();
    const espera = Math.min(60_000, 2_000 * 2 ** Math.min(falhas, 5));
    log(`[Kick] reconectando em ${Math.round(espera / 1000)} s (falha ${falhas})`);
    timerReconexao = setTimeout(conectar, espera);
  }

  async function conectar() {
    if (parado) return;
    limparTimers();
    try {
      canal ??= await obterCanal();
      const clientId = crypto.randomUUID();
      const conn = await postJson(`/v1/realtime/channels/${canal.id}/chat/connection`, {
        client: { id: clientId, type: 'web' },
        capabilities: { accepted_providers: [{ provider: 'centrifugo' }] },
      });
      const url = conn?.data?.connections?.find((c) => c.provider === 'centrifugo')?.credentials?.url;
      if (!url) throw new Error('chat/connection sem servidor centrifugo');
      const token = await novoToken(clientId);
      const sala = `chatrooms.${canal.chatroomId}.v2`;
      let proximoId = 1;

      ws = new WebSocket(url);
      ws.on('open', () => ws.send(JSON.stringify({ id: proximoId++, connect: { name: 'js', token } })));
      ws.on('message', (raw) => {
        for (const linha of String(raw).split('\n')) {
          if (!linha) continue;
          let m;
          try { m = JSON.parse(linha); } catch { continue; }
          if (Object.keys(m).length === 0) { ws.send('{}'); continue; } // ping -> pong
          if (m.error) { log(`[Kick] erro do servidor: ${JSON.stringify(m.error)}`); continue; }
          if (m.connect) {
            ws.send(JSON.stringify({ id: proximoId++, subscribe: { channel: sala } }));
            // renova o token 2 min antes de expirar
            if (m.connect.expires && m.connect.ttl) {
              const renovar = async () => {
                try { ws.send(JSON.stringify({ id: proximoId++, refresh: { token: await novoToken(clientId) } })); }
                catch (e) { log(`[Kick] falha ao renovar o token: ${e.message}`); ws.close(); return; }
                timerRefresh = setTimeout(renovar, Math.max(60, m.connect.ttl - 120) * 1000);
              };
              timerRefresh = setTimeout(renovar, Math.max(60, m.connect.ttl - 120) * 1000);
            }
            continue;
          }
          if (m.subscribe) { falhas = 0; log(`[Kick] conectado ao chat de ${slug}`); continue; }
          const pub = m.push?.pub?.data;
          if (!pub || pub.event !== 'App\\Events\\ChatMessageEvent') continue;
          let d;
          try { d = typeof pub.data === 'string' ? JSON.parse(pub.data) : pub.data; } catch { continue; }
          const message = contentToHtml(d?.content);
          if (!d?.sender?.username || !message) continue;
          onMessage({
            author: d.sender.username,
            message,
            avatar: null,
            timestamp: Date.parse(d.created_at) || Date.now(),
            platform: 'kick',
            rawId: `kick-${d.id}`,
          });
        }
      });
      ws.on('close', () => { ws = null; limparTimers(); agendarReconexao(); });
      ws.on('error', (e) => log(`[Kick] erro no WebSocket: ${e.message}`)); // 'close' vem em seguida
    } catch (e) {
      log(`[Kick] ${e.message}`);
      agendarReconexao();
    }
  }

  conectar();
  return {
    destroy() { parado = true; limparTimers(); try { ws?.close(); } catch {} },
    isDestroyed() { return parado; },
  };
}

module.exports = { startKickChat, contentToHtml, slugFromUrl };
