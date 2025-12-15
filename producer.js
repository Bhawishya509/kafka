// producer-or-admin.js
import kafka from "./kafka.js";
import { Partitioners } from "kafkajs";
async function dugu(topic, message) {
  const admin = kafka.admin();
  // optional producer (only used if message provided)
  const producer = kafka.producer({
    createPartitioner: Partitioners.DefaultPartitioner
  });

  




  
  try {
    await admin.connect();
    console.log("admin connected");

    // createTopics is idempotent — if topic exists it returns false (no new topics created)
    const created = await admin.createTopics({
      topics: [
        {
          topic,  // use the function arg
          numPartitions: 2,
          replicationFactor: 1,  //ea minimum 2 banna production ma bante hai
          // ager  name: "retention.ms", value: "-1"  // infinite
        configEntries: [{ name: "retention.ms", value: "3600000" },   // 1 hours
            { name: "retention.bytes", value: "100" }   // 100 MB
]

        },


        // ea second tropic example

//          {
//       topic: "TopicB",
//       numPartitions: 2,
//       replicationFactor: 1,
//         configEntries: [{ name: "retention.ms", value: "3600000" },   // 1 hours
//             { name: "retention.bytes", value: "100" }   // 100 MB
// ]
//     }
        
      ],
      waitForLeaders: true
    });

    console.log(created
      ? `Topic "${topic}" created successfully`
      : `Topic "${topic}" already exists or no new topic created`);

    // If a message was passed, send it
    if (typeof message !== "undefined") {
      // ensure producer connects
      await producer.connect();
      console.log("producer connected");
     
      let orderId=2; // Example orderId, replace with actual logic if needed
      const value = typeof message === "string" ? message : JSON.stringify(message);
      const result = await producer.send({
        topic,
        // messages: [{ key: orderId ? String(orderId) : "1", value}]
        messages: [{ value}]

      });

      console.log("message sent:", result);
      await producer.disconnect();
      console.log("producer disconnected");
    }
  } catch (err) {
    console.error("Kafka admin/producer error:", err);
    throw err;
  } finally {
    try {
      await admin.disconnect();
      console.log("admin disconnected");
    } catch (e) {
      // ignore
    }
  }
}

export default dugu;
