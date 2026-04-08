const http = require("http");
const fs = require("fs");
const WebSocket = require("ws");

const PORT = process.argv[2] || 3000;
const PUBLIC_URL = process.argv[3] || process.env.PUBLIC_URL;

if (!PORT || !PUBLIC_URL) {
    console.log("Uso: node server.js <PUERTO> <URL_PUBLICA>");
    process.exit(1);
}

function toWsUrl(url) {
    if (!url) return `ws://localhost:${PORT}`;
    try {
        const parsed = new URL(url);
        if (parsed.protocol === "http:") parsed.protocol = "ws:";
        if (parsed.protocol === "https:") parsed.protocol = "wss:";
        return parsed.toString();
    } catch (_) {
        return url;
    }
}

const MY_URL = toWsUrl(PUBLIC_URL);

const PING_INTERVAL = 2000;      
const PING_TIMEOUT = 5000;      
const PING_RETRIES = 3;          
const PULSE_TIMEOUT = 8000;      
const PEER_SYNC_INTERVAL = 5000; 

const MY_ID = "coordinator-Wendy-Karina-55223037";
const PRIORITY = Math.floor(1); 

let leader = {
    id: MY_ID,
    url: MY_URL,
    priority: PRIORITY
};

let peers = {};        
let peerSockets = {};  
let workers = {};
let workerSockets = {};

let dashboardClients = [];
let totalTimeouts = 0;
let totalTasks = 0;
let lastTaskResult = "Esperando resultado...";
let taskHistory = [];

let electionInProgress = false;

function broadcastToPeers(msg) {
    Object.values(peerSockets).forEach(ws => {
        if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify(msg));
        }
    });
}

function announceLeader(leaderInfo) {
    console.log(` Enviando leader-announce: ${leaderInfo.id} (prioridad ${leaderInfo.priority})`);
    broadcastToPeers({
        type: "leader-announce",
        data: leaderInfo
    });
}

function startElection() {
    if (electionInProgress) return;
    electionInProgress = true;
    console.log("🏁 Iniciando elección de nuevo líder...");
    const myCandidate = { id: MY_ID, url: MY_URL, priority: PRIORITY };
    announceLeader(myCandidate);
    setTimeout(() => { electionInProgress = false; }, 5000);
}

function checkLeaderHealth() {
    if (leader.id === MY_ID) return;
    const leaderPeer = Object.values(peers).find(p => p.id === leader.id);
    if (!leaderPeer) {
        console.log(" El líder ya no está en la lista de peers, iniciando elección...");
        startElection();
        return;
    }
    const now = Date.now();
    if (now - leaderPeer.lastPing > PING_TIMEOUT) {
        console.log(` El líder ${leader.id} no responde a los pings, iniciando elección...`);
        startElection();
    }
}

function autoConnectToPeer(peerUrl, peerId) {
    if (peerSockets[peerUrl]) return;
    if (peerUrl === MY_URL) return;
    console.log(`🔌 Auto-conectando a peer descubierto: ${peerId} (${peerUrl})`);
    connectToPeer(peerUrl);
}

const server = http.createServer((req, res) => {
    if (req.url.startsWith("/connect-peer")) {
        const url = new URL(req.url, `http://${req.headers.host}`);
        const peerUrl = url.searchParams.get("url");
        if (peerUrl) {
            console.log("🔗 Conectando manualmente a peer:", peerUrl);
            connectToPeer(peerUrl);
            res.writeHead(200, { "Content-Type": "application/json" });
            return res.end(JSON.stringify({ success: true, message: "Conectando a peer" }));
        }
        res.writeHead(400);
        return res.end("Missing url");
    }

    if (req.url === "/") {
        res.writeHead(200, { "Content-Type": "text/html" });
        return res.end(fs.readFileSync("index.html"));
    }

    if (req.url === "/styles.css") {
        res.writeHead(200, { "Content-Type": "text/css" });
        return res.end(fs.readFileSync("styles.css"));
    }

    res.writeHead(404);
    res.end("Not found");
});

const wss = new WebSocket.Server({ server });

console.log("=".repeat(50));
console.log(" COORDINADOR INICIADO");
console.log("=".repeat(50));
console.log(" ID:", MY_ID);
console.log(" Prioridad:", PRIORITY);
console.log(" URL Pública:", MY_URL);
console.log("=".repeat(50));

setTimeout(() => {
    if (Object.keys(peers).length === 0 && leader.id === MY_ID) {
        console.log("👑 Soy el primer coordinador, me declaro líder.");
        announceLeader(leader);
    }
}, 1000);

wss.on("connection", (ws, req) => {
    ws.on("message", (msg) => {
        let data;
        try { data = JSON.parse(msg); } catch { return; }

        switch (data.type) {
            case "dashboard":
                if (!dashboardClients.includes(ws)) {
                    dashboardClients.push(ws);
                    console.log("📊 Dashboard conectado");
                    sendInitialState(ws);
                }
                break;

            case "hello":
                if (!data.data) return;
                const peerId = data.data.id;
                const peerUrl = data.data.url;
                
                if (!peers[peerId] && peerUrl !== MY_URL) {
                    peers[peerId] = {
                        id: peerId,
                        url: peerUrl,
                        lastPing: Date.now(),
                        failCount: 0
                    };
                    if (peerUrl && !peerSockets[peerUrl]) {
                        peerSockets[peerUrl] = ws;
                    }
                    console.log(`🟢 HELLO recibido de: ${peerId} (${peerUrl})`);
                }

                ws.send(JSON.stringify({
                    type: "welcome",
                    data: {
                        knownPeers: Object.values(peers).map(p => ({ id: p.id, url: p.url })),
                        leader: leader,
                        workers: Object.values(workers)
                    }
                }));
                console.log(`📨 WELCOME enviado a: ${peerId} con ${Object.keys(workers).length} workers`);
                broadcastState();
                break;

            case "welcome":
                if (!data.data) return;
                console.log("📥 WELCOME recibido de otro coordinador");
                
                if (data.data.knownPeers) {
                    data.data.knownPeers.forEach(p => {
                        if (!peers[p.id] && p.url !== MY_URL) {
                            peers[p.id] = { ...p, lastPing: Date.now(), failCount: 0 };
                            console.log(`📡 Peer registrado vía welcome: ${p.id}`);
                            autoConnectToPeer(p.url, p.id);
                        }
                    });
                }

                if (Array.isArray(data.data.workers)) {
                    data.data.workers.forEach(w => {
                        if (!w || !w.id || !w.url) return;
                        if (!workers[w.id]) {
                            workers[w.id] = {
                                id: w.id,
                                url: w.url,
                                capabilities: w.capabilities || [],
                                lastPulse: Date.now(),
                                load: w.load || 0
                            };
                            console.log(`👷 Worker sincronizado vía welcome: ${w.id}`);
                        }
                    });
                }

                if (data.data.leader) {
                    const newLeader = data.data.leader;
                    if (newLeader.priority > leader.priority ||
                        (newLeader.priority === leader.priority && newLeader.id > leader.id)) {
                        leader = newLeader;
                        console.log(` Nuevo líder detectado vía welcome: ${leader.id}`);
                        broadcastState();
                    }
                }
                broadcastState();
                break;

            case "ping":
                ws.send(JSON.stringify({ type: "pong", data: { id: MY_ID } }));
                break;

            case "pong":
                if (data.data?.id && peers[data.data.id]) {
                    peers[data.data.id].lastPing = Date.now();
                    peers[data.data.id].failCount = 0;
                }
                break;

            case "leader-announce":
                if (!data.data) return;
                const candidate = data.data;
                if (candidate.priority > leader.priority ||
                    (candidate.priority === leader.priority && candidate.id > leader.id)) {
                    console.log(` Aceptando nuevo líder: ${candidate.id} (prioridad ${candidate.priority})`);
                    leader = candidate;
                    broadcastState();
                    announceLeader(leader);
                } else {
                    console.log(` Ignorando leader-announce de ${candidate.id} (prioridad ${candidate.priority} <= actual ${leader.priority})`);
                }
                break;

            case "worker-sync":
                if (!data.data || !data.data.id) return;
                if (!workers[data.data.id]) {
                    workers[data.data.id] = {
                        id: data.data.id,
                        url: data.data.url,
                        capabilities: data.data.capabilities || [],
                        lastPulse: Date.now(),
                        load: data.data.load || 0
                    };
                    console.log(` Worker sincronizado vía sync: ${data.data.id}`);
                    broadcastState();
                }
                break;

            case "register":
                if (!data.data) return;
                if (leader.id !== MY_ID) {
                    console.log(` Redirigiendo worker ${data.data.id} al líder ${leader.id}`);
                    return ws.send(JSON.stringify({ type: "redirect", data: leader }));
                }
                workers[data.data.id] = {
                    id: data.data.id,
                    url: data.data.url,
                    capabilities: data.data.capabilities || [],
                    lastPulse: Date.now(),
                    load: 0
                };
                workerSockets[data.data.id] = ws;
                console.log(" Worker registrado como líder:", data.data.id);
                ws.send(JSON.stringify({ type: "ack" }));
                broadcastToPeers({ type: "worker-sync", data: workers[data.data.id] });
                broadcastState();
                break;

            case "pulse":
                if (!data.data) return;
                if (leader.id !== MY_ID) {
                    return ws.send(JSON.stringify({ type: "redirect", data: leader }));
                }
                if (workers[data.data.id]) {
                    workers[data.data.id].lastPulse = Date.now();
                    workers[data.data.id].load = data.data.load;
                    ws.send(JSON.stringify({ type: "ack" }));
                    broadcastToPeers({ type: "worker-sync", data: workers[data.data.id] });
                }
                break;

            case "task-result":
                const resultText = data.data.status === "ok"
                    ? JSON.stringify(data.data.result, null, 2)
                    : "ERROR: " + data.data.error;
                lastTaskResult = resultText;
                taskHistory.unshift(resultText);
                taskHistory = taskHistory.slice(0, 5);
                console.log("✅ Resultado recibido");
                broadcastState();
                break;

            case "create-task":
                if (!data.data) return;
                if (leader.id !== MY_ID) {
                    lastTaskResult = "⚠ Soy BACKUP, no puedo ejecutar tareas";
                    broadcastState();
                    return;
                }
                const task = data.data;
                const candidates = Object.values(workers).filter(w => w.capabilities.includes(task.type));
                if (!candidates.length) {
                    lastTaskResult = "❌ No hay workers disponibles";
                    broadcastState();
                    return;
                }
                const best = candidates.sort((a, b) => a.load - b.load)[0];
                if (workerSockets[best.id]?.readyState === WebSocket.OPEN) {
                    totalTasks++;
                    console.log(" Tarea enviada a:", best.id);
                    workerSockets[best.id].send(JSON.stringify({ type: "task-assign", data: task }));
                } else {
                    lastTaskResult = "Worker desconectado";
                    broadcastState();
                }
                break;

            case "full-sync":
                if (data.data && data.data.workers) {
                    data.data.workers.forEach(w => {
                        if (!workers[w.id]) {
                            workers[w.id] = w;
                            console.log(`👷 Worker agregado por full-sync: ${w.id}`);
                        }
                    });
                }
                if (data.data && data.data.leader) {
                    if (data.data.leader.priority > leader.priority ||
                        (data.data.leader.priority === leader.priority && data.data.leader.id > leader.id)) {
                        leader = data.data.leader;
                        console.log(`👑 Líder actualizado por full-sync: ${leader.id}`);
                    }
                }
                broadcastState();
                break;
        }
    });

    ws.on("close", () => {
        dashboardClients = dashboardClients.filter(c => c !== ws);
        for (let id in workerSockets) {
            if (workerSockets[id] === ws) {
                delete workers[id];
                delete workerSockets[id];
                console.log("⚠ Worker desconectado:", id);
                if (leader.id === MY_ID) {
                    broadcastToPeers({ type: "worker-sync", data: { id, disconnected: true } });
                }
            }
        }
    });
});

function connectToPeer(url) {
    if (peerSockets[url]) {
        console.log("⚠ Ya conectado a:", url);
        return;
    }
    console.log("🔌 Conectando a peer:", url);
    const ws = new WebSocket(url);

    ws.on("open", () => {
        peerSockets[url] = ws;
        console.log("✅ Conectado a peer:", url);
        ws.send(JSON.stringify({
            type: "hello",
            data: { id: MY_ID, url: MY_URL, workers: Object.values(workers) }
        }));
        broadcastState();
    });

    ws.on("message", (msg) => {
        let data;
        try { data = JSON.parse(msg); } catch { return; }
        switch (data.type) {
            case "welcome":
                if (data.data.knownPeers) {
                    data.data.knownPeers.forEach(p => {
                        if (!peers[p.id] && p.url !== MY_URL) {
                            peers[p.id] = { ...p, lastPing: Date.now(), failCount: 0 };
                            autoConnectToPeer(p.url, p.id);
                        }
                    });
                }
                if (data.data.workers) {
                    data.data.workers.forEach(w => {
                        if (!workers[w.id]) {
                            workers[w.id] = { ...w, lastPulse: Date.now() };
                        }
                    });
                }
                if (data.data.leader && (data.data.leader.priority > leader.priority ||
                    (data.data.leader.priority === leader.priority && data.data.leader.id > leader.id))) {
                    leader = data.data.leader;
                    console.log(` Nuevo líder por welcome: ${leader.id}`);
                }
                broadcastState();
                break;
            case "leader-announce":
                if (data.data.priority > leader.priority ||
                    (data.data.priority === leader.priority && data.data.id > leader.id)) {
                    leader = data.data;
                    announceLeader(leader);
                    broadcastState();
                }
                break;
            case "ping":
                ws.send(JSON.stringify({ type: "pong", data: { id: MY_ID } }));
                break;
            case "pong":
                if (data.data?.id && peers[data.data.id]) {
                    peers[data.data.id].lastPing = Date.now();
                    peers[data.data.id].failCount = 0;
                }
                break;
            case "worker-sync":
                if (!workers[data.data.id]) {
                    workers[data.data.id] = data.data;
                    broadcastState();
                }
                break;
        }
    });

    ws.on("close", () => {
        for (let id in peers) {
            if (peers[id].url === url) {
                delete peers[id];
                break;
            }
        }
        delete peerSockets[url];
        console.log("❌ Desconectado de peer:", url);
        broadcastState();
        if (leader.id !== MY_ID && !peers[leader.id]) {
            console.log("⚠️ El líder se ha desconectado, iniciando elección...");
            startElection();
        }
    });
}

function sendInitialState(ws) {
    const now = Date.now();
    const state = {
        leader,
        myId: MY_ID,
        priority: PRIORITY,
        role: leader.id === MY_ID ? "PRIMARY" : "BACKUP",
        totalTasks,
        peers: Object.keys(peers),
        workers: Object.values(workers).map(w => ({
            id: w.id,
            load: w.load,
            capabilities: w.capabilities,
            active: (now - w.lastPulse) < PULSE_TIMEOUT
        })),
        totalWorkers: Object.keys(workers).length,
        totalPeers: Object.keys(peers).length,
        totalTimeouts,
        lastTaskResult,
        taskHistory
    };
    ws.send(JSON.stringify({ type: "state", data: state }));
}

function broadcastState() {
    const now = Date.now();
    const state = {
        leader,
        myId: MY_ID,
        priority: PRIORITY,
        role: leader.id === MY_ID ? "PRIMARY" : "BACKUP",
        totalTasks,
        peers: Object.keys(peers),
        workers: Object.values(workers).map(w => ({
            id: w.id,
            load: w.load,
            capabilities: w.capabilities,
            active: (now - w.lastPulse) < PULSE_TIMEOUT
        })),
        totalWorkers: Object.keys(workers).length,
        totalPeers: Object.keys(peers).length,
        totalTimeouts,
        lastTaskResult,
        taskHistory
    };
    dashboardClients.forEach(c => {
        if (c.readyState === WebSocket.OPEN) {
            c.send(JSON.stringify({ type: "state", data: state }));
        }
    });
}

// ========== TIMERS Y MANTENIMIENTO ==========
setInterval(() => {
    const now = Date.now();
    let changed = false;
    for (let id in peers) {
        const peer = peers[id];
        if (now - peer.lastPing > PING_TIMEOUT) {
            peer.failCount = (peer.failCount || 0) + 1;
            if (peer.failCount >= PING_RETRIES) {
                console.log(`💀 Peer ${id} (${peer.url}) considerado caído (${peer.failCount} fallos)`);
                delete peers[id];
                if (peerSockets[peer.url]) {
                    peerSockets[peer.url].close();
                    delete peerSockets[peer.url];
                }
                changed = true;
                totalTimeouts++;
            } else {
                console.log(`⚠️ Peer ${id} no responde al ping (fallo ${peer.failCount}/${PING_RETRIES})`);
            }
        }
    }
    if (changed) {
        broadcastState();
        if (leader.id !== MY_ID && !peers[leader.id]) {
            startElection();
        }
    }
}, PING_INTERVAL);

// Verificar salud del líder
setInterval(() => {
    checkLeaderHealth();
}, PING_INTERVAL);

// Sincronización periódica completa entre peers
setInterval(() => {
    if (Object.keys(peerSockets).length > 0) {
        console.log(`🔄 Sincronización periódica: ${Object.keys(workers).length} workers, ${Object.keys(peers).length} peers`);
        broadcastToPeers({
            type: "full-sync",
            data: { workers: Object.values(workers), leader: leader }
        });
    }
}, PEER_SYNC_INTERVAL);

// Envío de pings a todos los peers
setInterval(() => {
    Object.values(peerSockets).forEach(ws => {
        if (ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify({ type: "ping", data: { id: MY_ID } }));
        }
    });
}, PING_INTERVAL);

// Actualización del dashboard cada 1 segundo
setInterval(broadcastState, 1000);

// Limpieza de workers inactivos (sin pulso)
setInterval(() => {
    const now = Date.now();
    let removed = 0;
    Object.keys(workers).forEach(id => {
        if (now - workers[id].lastPulse > PULSE_TIMEOUT) {
            delete workers[id];
            delete workerSockets[id];
            removed++;
        }
    });
    if (removed > 0) {
        console.log(`🧹 Limpiados ${removed} workers inactivos (sin pulso)`);
        broadcastState();
    }
}, PULSE_TIMEOUT / 2);

// Iniciar servidor
server.listen(PORT, () => {
    console.log(`\n🚀 Servidor corriendo en: http://localhost:${PORT}`);
    console.log(`📊 Dashboard disponible en: http://localhost:${PORT}\n`);
});