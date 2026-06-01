const { Kafka } = require('kafkajs');

// 1. Initialize the Kafka client
const kafka = new Kafka({
  clientId: 'techday-consumer',
  brokers: ['localhost:9092']
});

// 2. Create a consumer instance with a specific groupId
// Consumers sharing the same groupId will load-balance the partitions
const consumer = kafka.consumer({ groupId: 'techday-group' });

const run = async () => {
  // Connect to the broker
  await consumer.connect();
  console.log('🚀 Consumer connected successfully to Kafka broker!');

  // Subscribe to the topic 'techday-events'
  // fromBeginning: true reads messages from the start of the log if no offsets are committed
  await consumer.subscribe({ topic: 'techday-events', fromBeginning: true });

  // Run the consumer loop
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const parsedValue = JSON.parse(message.value.toString());
      console.log(`📥 [Consumer] Received on Topic: "${topic}" | Partition: ${partition} | Offset: ${message.offset}`);
      console.log(`   Key: ${message.key ? message.key.toString() : 'null'}`);
      console.log(`   Payload:`, parsedValue);
      console.log(`   Processed at: ${new Date().toLocaleTimeString()}\n`);
    }
  });
};

run().catch(error => {
  console.error('❌ [Consumer] Critical error during execution:', error);
  process.exit(1);
});
