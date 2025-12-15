import kafka from "./kafka.js";
import connectDb from "./config.js"
 const consumer = kafka.consumer({ groupId: "insert_group" });
let model=null
 let buffer=[];
 let chunkSize=1000;
 const startConsumer = async (topic) => {
   model= await connectDb();
  await consumer.connect();
  await consumer.subscribe({ topic: topic, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {

        //  if (!message.value) return;
        const data = JSON.parse(message.value.toString());
          
        buffer.push({
  name: data.name,
  age: data.age
})


        if(buffer.length>=chunkSize){
          await model.insertMany(buffer,{ ordered: false })
          buffer=[]
        }
        // await model.create({
        //   name: data.name,
        //   age: data.age
        // });

       

        
      } catch (err) {
        console.error("Mongo save error:", err);
      }
    },
  });
};
export default startConsumer;


const shutdown = async () => {
  try {
    if (buffer.length > 0 && model) {
      await model.insertMany(buffer,{ ordered: false });
      buffer = [];
    }
    await consumer.disconnect();
    process.exit(0);
  } catch (e) {
    console.error("Shutdown error", e);
    process.exit(1);
  }
};
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);