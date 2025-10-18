const express = require('express');
const cors = require('cors');
const { Kafka } = require('kafkajs');

const app = express();
app.use(express.json());

app.use(cors());

const kafka = new Kafka({ clientId: 'api', brokers: ['localhost:9092'] });
const producer = kafka.producer();

app.post('/transactions', async (req, res) => {
    const txn = req.body;
    txn.transactionId = txn.transactionId || Date.now().toString();

    await producer.connect();
    await producer.send({
        topic: 'txn.commands',
        messages: [{ key: txn.transactionId, value: JSON.stringify(txn) }],
    });
    await producer.disconnect();

    res.json({ status: 'ok', transactionId: txn.transactionId });
});

app.listen(3000, () => console.log('API listening on http://localhost:3000'));
