const WebSocket = require('ws');
const http = require('http');

const server = http.createServer();
const wss = new WebSocket.Server({ server });

const senders = new Map();        // deviceId -> { ws, name }
const senderWatchers = new Map(); // deviceId -> Set<viewerWs>
const viewers = new Set();
const watching = new Map();       // viewerWs -> deviceId

function broadcastDeviceList() {
  const list = [];
  for (const [id, info] of senders.entries()) list.push({ id, name: info.name });
  const msg = JSON.stringify({ type: 'device_list', devices: list });
  for (const v of viewers) if (v.readyState === WebSocket.OPEN) v.send(msg);
}

wss.on('connection', (ws) => {
  ws.role = null;
  ws.deviceId = null;

  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      if (ws.role === 'sender' && ws.deviceId) {
        const watchers = senderWatchers.get(ws.deviceId);
        if (watchers) for (const v of watchers) if (v.readyState === WebSocket.OPEN) v.send(data);
      }
      return;
    }

    let msg;
    try { msg = JSON.parse(data.toString()); } catch (e) { return; }

    if (msg.type === 'register_sender') {
      ws.role = 'sender';
      ws.deviceId = msg.deviceId;
      senders.set(msg.deviceId, { ws, name: msg.name || msg.deviceId });
      if (!senderWatchers.has(msg.deviceId)) senderWatchers.set(msg.deviceId, new Set());
      broadcastDeviceList();
    } else if (msg.type === 'register_viewer') {
      ws.role = 'viewer';
      viewers.add(ws);
      const list = [];
      for (const [id, info] of senders.entries()) list.push({ id, name: info.name });
      ws.send(JSON.stringify({ type: 'device_list', devices: list }));
    } else if (msg.type === 'watch') {
      const prev = watching.get(ws);
      if (prev && senderWatchers.has(prev)) senderWatchers.get(prev).delete(ws);
      watching.set(ws, msg.deviceId);
      if (!senderWatchers.has(msg.deviceId)) senderWatchers.set(msg.deviceId, new Set());
      senderWatchers.get(msg.deviceId).add(ws);
    } else if (msg.type === 'stop_watch') {
      const prev = watching.get(ws);
      if (prev && senderWatchers.has(prev)) senderWatchers.get(prev).delete(ws);
      watching.delete(ws);
    } else if (msg.type === 'switch') {
      const deviceId = watching.get(ws);
      const sender = senders.get(deviceId);
      if (sender && sender.ws.readyState === WebSocket.OPEN) {
        sender.ws.send(JSON.stringify({ type: 'switch' }));
      }
    }
  });

  ws.on('close', () => {
    if (ws.role === 'sender' && ws.deviceId) {
      senders.delete(ws.deviceId);
      senderWatchers.delete(ws.deviceId);
      broadcastDeviceList();
    }
    if (ws.role === 'viewer') {
      viewers.delete(ws);
      const prev = watching.get(ws);
      if (prev && senderWatchers.has(prev)) senderWatchers.get(prev).delete(ws);
      watching.delete(ws);
    }
  });
});

const PORT = process.env.PORT || 10000;
server.listen(PORT, () => console.log('Relay server running on port ' + PORT));
