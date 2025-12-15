// import { Kafka,logLevel } from "kafkajs";
// const kafka=new Kafka({
//     clientId:"my-app",
//     ssl:false,
//     brokers:["localhost:9092"],
//     retry:{
//         initialRetryTime:300,
//         retries:8
//     },
//     logLevel:logLevel.ERROR
// })
// export default kafka;

// kafka.js
import { Kafka, logLevel } from "kafkajs";

const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID || "my-app",
  ssl: false,
  brokers: process.env.KAFKA_BROKERS ? process.env.KAFKA_BROKERS.split(",") : ["localhost:9092"],
  retry: {
    initialRetryTime: 300,
    retries: 8
  },
  logLevel: logLevel.ERROR
});

export default kafka;
