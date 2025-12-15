// producer-or-admin.js
import kafka from "./kafka.js";
import { Partitioners } from "kafkajs";

let admin = null;
let producer = null;
let initialized = false;
  

const initKafka = async () => {
  if (initialized) return;
  admin = kafka.admin();
  producer = kafka.producer({
      createPartitioner: Partitioners.DefaultPartitioner,
        idempotent: true,
         maxInFlightRequests: 1,
  });

  await admin.connect();
  await producer.connect();
  initialized = true;
  console.log("Kafka admin & producer connected");
};

 const getAdmin = () => {
  if (!admin) throw new Error("Kafka admin not initialized. Call initKafka() first.");
  return admin;
};

     const getProducer = () => {
  if (!producer) throw new Error("Kafka producer not initialized. Call initKafka() first.");
  return producer;
};


const disconnectKafka = async () => {
  if (!initialized) return;
  try { await producer.disconnect(); } catch (e) { console.warn("producer disconnect err", e); }
  try { await admin.disconnect(); } catch (e) { console.warn("admin disconnect err", e); }
  initialized = false;
  console.log("Kafka disconnected");
};

export { initKafka, getAdmin, getProducer, disconnectKafka }