// producer-or-admin.js
import { getAdmin, getProducer } from "./kafkaClient.js";
import { CompressionTypes } from "kafkajs";

   const ensureTopic = async (topic, DEFAULT_PARTITIONS, DEFAULT_REPLICATION) => {
  const admin = getAdmin();
  // Use correct retention bytes (100 MB example)
  const retentionBytes = String(100 * 1024 * 1024); 

  const created = await admin.createTopics({
    topics: [
      {
        topic,
        numPartitions: DEFAULT_PARTITIONS,
        replicationFactor: DEFAULT_REPLICATION,
        configEntries: [
          { name: "retention.ms", value: "3600000" }, // 1 hour
          { name: "retention.bytes", value: retentionBytes }
        ]
      }
    ],
    waitForLeaders: true
  });

  console.log(created ? `Topic "${topic}" created` : `Topic "${topic}" exists or no new topic created`);
  return created;
};



 const sendMessage = async (topic, message, key , attempts = 5) => {
  const producer = getProducer();
  const value = typeof message === "string" ? message : JSON.stringify(message);
  const messages = [{ key: key ? String(key) : undefined, value }];

  for (let i = 1; i <= attempts; i++) {
    try {
      const res = await producer.send({
        topic,
        messages,
        compression: CompressionTypes.GZIP,
      });
      return res;
    } catch (err) {
      console.warn(`producer.send attempt ${i} failed:`, err && err.message ? err.message : err);
      if (i === attempts) {
        console.error("producer.send all attempts failed");
        throw err;
      }
      // exponential backoff
      await new Promise(r => setTimeout(r, 100 * Math.pow(2, i)));
    }
  }
};


export { ensureTopic, sendMessage };

/*

import kafka from "./kafka.js";
import { Partitioners ,CompressionTypes } from "kafkajs";
import { getAdmin, getProducer } from "./kafkaClient.js";
  const admin = kafka.admin();
  // optional producer (only used if message provided)
  const producer = kafka.producer({
    createPartitioner: Partitioners.DefaultPartitioner
  });
*/
  
//   try {
//     await admin.connect();
//     console.log("admin connected");

//     // createTopics is idempotent — if topic exists it returns false (no new topics created)
//     const created = await admin.createTopics({
//       topics: [
//         {
//           topic,  // use the function arg
//           numPartitions: 2,
//           replicationFactor: 1,
//           // ager  name: "retention.ms", value: "-1"  // infinite
//         configEntries: [{ name: "retention.ms", value: "3600000" },   // 1 hours
//             { name: "retention.bytes", value: "100" }   // 100 MB
// ]

//         },


//         // ea second tropic example

// //          {
// //       topic: "TopicB",
// //       numPartitions: 2,
// //       replicationFactor: 1,
// //         configEntries: [{ name: "retention.ms", value: "3600000" },   // 1 hours
// //             { name: "retention.bytes", value: "100" }   // 100 MB
// // ]
// //     }
        
//       ],
//       waitForLeaders: true
//     });

//     console.log(created
//       ? `Topic "${topic}" created successfully`
//       : `Topic "${topic}" already exists or no new topic created`);

//     // If a message was passed, send it
//     if (typeof message !== "undefined") {
//       // ensure producer connects
//       await producer.connect();
//       console.log("producer connected");
     
//       let orderId=2; // Example orderId, replace with actual logic if needed
//       const value = typeof message === "string" ? message : JSON.stringify(message);
//       const result = await producer.send({
//         topic,
//         // messages: [{ key: orderId ? String(orderId) : "1", value}]
//         messages: [{ value}]

//       });

//       console.log("message sent:", result);
//       await producer.disconnect();
//       console.log("producer disconnected");
//     }
//   } catch (err) {
//     console.error("Kafka admin/producer error:", err);
//     throw err;
//   } finally {
//     try {
//       await admin.disconnect();
//       console.log("admin disconnected");
//     } catch (e) {
//       // ignore
//     }
//   }
// }

// export default dugu;
