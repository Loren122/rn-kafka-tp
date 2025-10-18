// orchestrator.js
const { Kafka } = require('kafkajs');

const kafka = new Kafka({ clientId: 'orchestrator', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'orchestrator-group' });
const producer = kafka.producer();

const run = async () => {
    await consumer.connect();
    await producer.connect();
    await consumer.subscribe({ topic: 'txn.commands', fromBeginning: false });

    console.log('Orchestrator conectado y suscrito a txn.commands');

    await consumer.run({
        eachMessage: async ({ message }) => {
            let txn;
            let transactionId;

            try {
                txn = JSON.parse(message.value.toString());
                transactionId = message.key?.toString() || txn.transactionId;

                console.log(`Procesando transacción ${transactionId}...`);

                // Simulación antifraude: 20% chance de Reversed
                const isFraud = Math.random() < 0.2;

                const events = [
                    { type: 'FundsReserved', payload: txn },
                    { type: 'FraudChecked', payload: { ...txn, fraud: isFraud } },
                    { type: isFraud ? 'Reversed' : 'Committed', payload: txn },
                    { type: 'Notified', payload: txn },
                ];

                for (const event of events) {
                    console.log(`Publicando evento: ${event.type} para ${transactionId}`);
                    await producer.send({
                        topic: 'txn.events',
                        messages: [{ key: transactionId, value: JSON.stringify(event) }],
                    });
                    // delay de 300ms para la app RN
                    await new Promise((r) => setTimeout(r, 300));
                }

                console.log(`Transacción ${transactionId} procesada completamente.`);

            } catch (err) {
                console.error(`Error procesando transacción ${transactionId || 'unknown'}:`, err);
                try {
                    await producer.send({
                        topic: 'txn.dlq',
                        messages: [{ key: transactionId || 'unknown', value: message.value }],
                    });
                    console.log(`Mensaje enviado a DLQ: ${transactionId || 'unknown'}`);
                } catch (dlqErr) {
                    console.error('Error enviando a DLQ:', dlqErr);
                }
            }
        },
    });
};

run().catch((err) => {
    console.error('Error crítico en orchestrator:', err);
    process.exit(1);
});

