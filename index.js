import express from "express";
import cors from "cors";
import  dugu from "./producer.js";
const app=express();

app.use(cors({
  methods:["GET","POST","PUT","DELETE"],
  origin:"*",
  allowedHeaders:["Content-Type","Authorization"],
  optionsSuccessStatus:200,
  preflightContinue:false
}))

app.use(express.json());
app.use(express.urlencoded({extended:true}));
app.get("/",async (req,res)=>
{
 
  for(let i=1;i<=5;i++)
  {
  let ress=await dugu("TestTopic",{name:"dugu",age:24}, );

  }
  res.send("message sent")
  //
  // const {message}=req.query
});

app.listen(6060,()=>
{
  console.log("sever is runing")
})