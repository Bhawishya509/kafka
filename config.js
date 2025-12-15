import mongoose from "mongoose";


const scema=new mongoose.Schema({
  name:{
    Types:String
  },
    age:{
      Types:Number
    }
  
})






async function connectDb(collectionName="users")
{
const usermodel=mongoose.model(collectionName,scema);

await mongoose.connect("mongodb://localhost:27017/dugu")
return usermodel;
}
export default connectDb