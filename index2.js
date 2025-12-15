import express from "express";
import cors from "cors";
import { initKafka, disconnectKafka } from "./kafkaClient.js";
import { ensureTopic, sendMessage } from "./producer2.js";
import startConsumer  from "./consumer2.js";
// import data from "./data.js";
const app = express();
app.use(cors());
app.use(express.json());

const PORT = process.env.PORT || 6060;
const DEFAULT_PARTITIONS = Number(process.env.TOPIC_PARTITIONS) || 6;
const BROKERS = process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(",") : ["localhost:9092"];
const DEFAULT_REPLICATION = Number(process.env.TOPIC_REPLICATION) || Math.min(3, BROKERS.length);
const ATTEMPTS = Number(process.env.ATTEMPTS) || 5;
const topic = "data_Insert";


app.get("/health", (req, res) => res.json({ ok: true }));




app.get("/ins", async (req, res) => {
  try {

    res.json({"data":"sending SucessFull"});
 const BATCH_SIZE = 1000; 
 


    for (let i = 0; i < data.length; i += BATCH_SIZE) {
      const batch = data.slice(i, i + BATCH_SIZE);   


      // express wo full 

     
  
      
      await Promise.all(
        batch.map((item, idx) =>  
          sendMessage(topic, { name: item.name, age: item.age }, i + idx, ATTEMPTS)
        )
      );

      if (i % 10000 === 0) {
        console.log(`Messages sent: ${i}`);
      }
    }

    
  } catch (err) {
    console.error("send error:", err);
    res.status(500).send("error sending messages");
  }
});


async function start(topic = "TestTopic") {
  try {
    await initKafka();
    // Optionally create Topic once at startup (dev)
    await ensureTopic(topic, DEFAULT_PARTITIONS, DEFAULT_REPLICATION);
    await startConsumer(topic);
    app.listen(PORT, () => console.log("Server running on", PORT));
  } catch (err) {
    console.error("Startup error:", err);
    process.exit(1);
  }
}

start(topic);

const shutdown = async () => {
  console.log("Shutting down...");
  try { await disconnectKafka(); } catch (e) { console.warn(e); }
  process.exit(0);
};
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

