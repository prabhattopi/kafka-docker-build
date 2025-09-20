import { Kafka } from 'kafkajs';

// 1. Create a Kafka client
const kafka = new Kafka({
  clientId: 'my-consumer',
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'order-processing-group' });
const topic = 'orders';

const runConsumer = async () => {
  try {
    // 2. Connect the consumer
    await consumer.connect();
    console.log("✅ Consumer connected successfully.");

    // 3. Subscribe to the topic
    await consumer.subscribe({ topic: topic, fromBeginning: true });

    // 4. Run the consumer to listen for messages
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const order = JSON.parse(message.value.toString());
        console.log(`📥 Received new order!
          Topic: ${topic}
          Partition: ${partition}
          Order ID: ${order.orderId}
          Product: ${order.product}
        `);
      },
    });
  } catch (error) {
    console.error("❌ Error connecting or running consumer:", error);
  }
};

runConsumer();