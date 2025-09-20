import { Kafka } from 'kafkajs';
import { faker } from '@faker-js/faker';

// 1. Create a Kafka client
const kafka = new Kafka({
  clientId: 'my-producer',
  brokers: ['localhost:9092'], // Kafka broker address
});

const producer = kafka.producer();
const topic = 'orders';

const runProducer = async () => {
  try {
    // 2. Connect the producer
    await producer.connect();
    console.log("✅ Producer connected successfully.");

    // 3. Send a new message every second
    setInterval(async () => {
      const orderMessage = {
        orderId: faker.string.uuid(),
        product: faker.commerce.productName(),
        quantity: faker.number.int({ min: 1, max: 5 }),
        price: parseFloat(faker.commerce.price()),
        customer: {
          name: faker.person.fullName(),
          email: faker.internet.email(),
        },
        timestamp: new Date().toISOString(),
      };

      await producer.send({
        topic: topic,
        messages: [{ value: JSON.stringify(orderMessage) }],
      });

      console.log(`📦 Sent order: ${orderMessage.orderId}`);
    }, 1000); // Send a message every 1000ms (1 second)

  } catch (error) {
    console.error("❌ Error connecting or sending message:", error);
  }
};

runProducer();