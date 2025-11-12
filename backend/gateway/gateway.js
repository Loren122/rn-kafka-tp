const WebSocket = require('ws');
const { Kafka } = require('kafkajs');

const kafka = new Kafka({ clientId: 'gateway', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'gateway-group' });

// Servidor WebSocket en puerto 3001
const wss = new WebSocket.Server({ port: 3001 });

const clients = new Map(); // transactionId → ws

wss.on('connection', (ws) => {
    ws.on('message', (msg) => {
        try {
            const { userId, transactionId } = JSON.parse(msg);
            console.log(`Cliente suscripto: userId=${userId}, txn=${transactionId}`);
            clients.set(transactionId, ws);
        } catch (err) {
            console.error('Error parsing mensaje del cliente:', err);
        }
    });

    ws.on('close', () => {
        for (const [txnId, client] of clients.entries()) {
            if (client === ws) clients.delete(txnId);
        }
    });
});

const run = async () => {
    await consumer.connect();
    await consumer.subscribe({ topic: 'txn.events', fromBeginning: false });

    console.log('Gateway conectado a Kafka y escuchando txn.events');
    await consumer.run({
        eachMessage: async ({ message }) => {
            const key = message.key?.toString();
            const event = JSON.parse(message.value.toString());
            const ws = clients.get(key);
            if (ws && ws.readyState === WebSocket.OPEN) {
                ws.send(JSON.stringify(event));
            }
        },
    });
};

run().catch(console.error);
console.log('WebSocket Gateway escuchando en ws://localhost:3001');
