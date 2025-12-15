// consumer.js
import kafka from "./kafka.js";

const consumer = kafka.consumer({ groupId: "test-group" });

async function startConsumer(topic = "TestTopic") {
  await consumer.connect();
  console.log("consumer connected");
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const value = message.value ? message.value.toString() : null;
      console.log({ topic, partition, value });
    }
  });
}

startConsumer().catch((e) => {
  console.error("consumer error", e);
  process.exit(1);
});
