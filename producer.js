const { Kafka } = require('kafkajs');

// 1. Initialize the Kafka client
const kafka = new Kafka({
  clientId: 'techday-producer',
  brokers: ['localhost:9092']
});

// 2. Create a producer instance
const producer = kafka.producer();

const run = async () => {
  // Connect to the broker
  await producer.connect();
  console.log('🚀 Producer connected successfully to Kafka broker!');

  let count = 0;
  // Send a message every 3 seconds
  setInterval(async () => {
    try {
      count++;
      const messagePayload = {
        id: count,
        event: 'USER_CLICK_EVENT',
        timestamp: new Date().toISOString(),
        payload: {
          userId: `user_${Math.floor(Math.random() * 1000)}`,
          page: '/home',
          durationMs: Math.floor(Math.random() * 5000)
        }
      };

      // Send the payload to the topic 'techday-events'
      await producer.send({
        topic: 'techday-events',
        messages: [
          {
            // key determines which partition the message goes to (same key -> same partition)
            key: `user-group-${count % 3}`, 
            value: JSON.stringify(messagePayload)
          }
        ]
      });

      console.log(`✉️ [Producer] Successfully sent message #${count}:`, messagePayload);
    } catch (error) {
      console.error('❌ [Producer] Error sending message:', error);
    }
  }, 3000);
};

run().catch(error => {
  console.error('❌ [Producer] Critical error during execution:', error);
  process.exit(1);
});
