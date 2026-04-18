const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const cors = require('cors');
const path = require('path');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = 3000;

// Middleware
app.use(cors());
app.use(express.static(path.join(__dirname, 'public')));

// Base de datos
const db = {
    ambulances: [
        { id: 'AMB-001', unit: 'A-42', driver: 'Carlos Martínez', phone: '555-123-4567', 
          lat: 20.5890, lng: -100.3900, status: 'available', fuel: 85, lastUpdate: Date.now() },
        { id: 'AMB-002', unit: 'A-15', driver: 'Ana López', phone: '555-987-6543', 
          lat: 20.5950, lng: -100.3950, status: 'available', fuel: 92, lastUpdate: Date.now() }
    ],
    emergencies: [],
    clients: new Set() // Para tracking de conexiones
};

// WebSocket
wss.on('connection', (ws, req) => {
    const clientIp = req.socket.remoteAddress;
    console.log(`📱 Nueva conexión: ${clientIp}`);
    db.clients.add(ws);
    
    // Enviar INIT inmediatamente
    sendToClient(ws, {
        type: 'INIT',
        data: { 
            ambulances: db.ambulances, 
            emergencies: db.emergencies,
            timestamp: Date.now()
        }
    });

    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);
            console.log('📨 Recibido:', data.type, data);
            handleMessage(data, ws);
        } catch (e) {
            console.error('Error parseando:', e);
            sendToClient(ws, { type: 'ERROR', message: 'JSON inválido' });
        }
    });

    ws.on('close', () => {
        console.log('📱 Conexión cerrada');
        db.clients.delete(ws);
    });

    ws.on('error', (err) => {
        console.error('WebSocket error:', err);
        db.clients.delete(ws);
    });
});

function handleMessage(data, ws) {
    switch(data.type) {
        case 'EMERGENCY_REPORT':
            handleEmergencyReport(data, ws);
            break;
            
        case 'TEST_FROM_MOBILE':
            handleTestMessage(data, ws);
            break;
            
        case 'OPERATOR_LOCATION':
            handleLocationUpdate(data);
            break;
            
        case 'OPERATOR_STATUS':
            handleStatusChange(data);
            break;
            
        default:
            sendToClient(ws, { type: 'ERROR', message: 'Tipo desconocido' });
    }
}

function handleEmergencyReport(data, ws) {
    const payload = data.payload || data;
    
    // Crear emergencia
    const emergency = {
        id: 'EMG-' + Date.now(),
        ...payload,
        status: 'active',
        timestamp: Date.now(),
        assignedTo: null,
        reportedAt: new Date().toISOString()
    };

    // Buscar ambulancia disponible
    const availableIndex = db.ambulances.findIndex(a => a.status === 'available');
    
    if (availableIndex !== -1) {
        // Asignar automáticamente
        const amb = db.ambulances[availableIndex];
        amb.status = 'busy';
        amb.lastAssignment = Date.now();
        emergency.assignedTo = amb.id;
        emergency.assignmentTime = new Date().toISOString();
        
        console.log(`🚨 Emergencia asignada a ${amb.unit}`);
        
        // Broadcast a TODOS los clientes (web y apps)
        broadcast({
            type: 'EMERGENCY_ASSIGNED',
            emergency: emergency,
            ambulance: amb,
            message: `Unidad ${amb.unit} asignada a emergencia`,
            timestamp: Date.now()
        });
        
        // Confirmación específica al emisor
        sendToClient(ws, {
            type: 'ASSIGNMENT_CONFIRMED',
            emergency: emergency,
            ambulance: amb
        });
        
    } else {
        // Sin unidades disponibles - En cola
        console.log('⏳ Emergencia en cola (sin unidades)');
        
        broadcast({
            type: 'EMERGENCY_QUEUED',
            emergency: emergency,
            message: 'En cola - esperando unidad disponible',
            queuePosition: db.emergencies.filter(e => e.status === 'active' && !e.assignedTo).length + 1
        });
    }
    
    db.emergencies.push(emergency);
    
    // Actualizar a todos
    broadcast({
        type: 'DATA_UPDATE',
        ambulances: db.ambulances,
        emergencies: db.emergencies.filter(e => e.status === 'active')
    });
}

function handleTestMessage(data, ws) {
    console.log('🧪 Test recibido:', data.payload);
    
    broadcast({
        type: 'MOBILE_TEST_RECEIVED',
        message: data.payload?.message || 'Linqueados bro',
        device: data.payload?.device || 'Desconocido',
        timestamp: Date.now(),
        payload: data.payload
    });
    
    // Confirmar al emisor
    sendToClient(ws, { type: 'TEST_CONFIRMED' });
}

function handleLocationUpdate(data) {
    const amb = db.ambulances.find(a => a.id === data.ambulanceId);
    if (amb) {
        amb.lat = data.lat;
        amb.lng = data.lng;
        amb.fuel = data.fuel;
        amb.lastUpdate = Date.now();
        
        broadcast({
            type: 'AMBULANCE_UPDATE',
            ambulance: amb
        });
    }
}

function handleStatusChange(data) {
    const amb = db.ambulances.find(a => a.id === data.ambulanceId);
    if (amb) {
        amb.status = data.status;
        broadcast({
            type: 'STATUS_CHANGED',
            ambulanceId: amb.id,
            status: data.status,
            timestamp: Date.now()
        });
    }
}

// Helpers
function sendToClient(ws, data) {
    if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(data));
    }
}

function broadcast(data) {
    let count = 0;
    db.clients.forEach(client => {
        if (client.readyState === WebSocket.OPEN) {
            try {
                client.send(JSON.stringify(data));
                count++;
            } catch (e) {
                console.error('Error enviando a cliente:', e);
            }
        }
    });
    console.log(`📡 Broadcast a ${count} clientes:`, data.type);
}

// HTTP API (fallback)
app.post('/api/emergency', (req, res) => {
    const emergency = {
        id: 'EMG-' + Date.now(),
        ...req.body,
        status: 'active',
        timestamp: Date.now()
    };
    
    const available = db.ambulances.find(a => a.status === 'available');
    if (available) {
        available.status = 'busy';
        emergency.assignedTo = available.id;
        broadcast({ type: 'EMERGENCY_ASSIGNED', emergency, ambulance: available });
    }
    
    db.emergencies.push(emergency);
    res.json({ success: true, emergency });
});

app.get('/api/status', (req, res) => {
    res.json({
        ambulances: db.ambulances,
        activeEmergencies: db.emergencies.filter(e => e.status === 'active'),
        timestamp: Date.now()
    });
});

server.listen(PORT, '0.0.0.0', () => {
    console.log(`🚑 Servidor Vitalink listo en puerto ${PORT}`);
    console.log(`📡 WebSocket: ws://localhost:${PORT} o wss://[ngrok-url]`);
    console.log(`🌐 HTTP: http://localhost:${PORT}`);
});
