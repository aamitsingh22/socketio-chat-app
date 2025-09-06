import express from "express";
//it is needed to import http when attach webSocket to the same Server
import {createServer} from "http";
//We use fileURLToPath to convert that URL into a real filesystem path,I mean the path your operating system (Windows, Linux, macOS) uses to locate files on disk — not a URL
import { fileURLToPath } from "url";
import { dirname, join } from "path";
import { Server } from "socket.io";
import sqlite3 from 'sqlite3';
import { open } from 'sqlite';
import { availableParallelism } from "node:os";
import cluster from 'node:cluster';
import { createAdapter,setupPrimary } from "@socket.io/cluster-adapter";

//open the database file
const db = await open({
    filename : 'chat.db',
    driver : sqlite3.Database
});

// Create messages table (ignore Client_offset column)
await db.exec(
   `CREATE TABLE IF NOT EXISTS messages (
   id INTEGER PRIMARY KEY AUTOINCREMENT,
   client_offset TEXT UNIQUE,
   content TEXT);`
); 

if(cluster.isPrimary){
   const numCPUs = availableParallelism();
   //create one worker per available core
   for(let i = 0; i < numCPUs; i++){
    cluster.fork({
        PORT : 3000 + i
    });
   }
   //set up the adapter on the primary thread
   setupPrimary();
}
else{
    const app = express();
    const server = createServer(app);
    const io = new Server(server,{
        connectionStateRecovery: {},
        //set up the adapter on each worker thread
        adapter: createAdapter()
    });

//import.meta.url, which is a file URL.
const __dirname = dirname(fileURLToPath(import.meta.url));

// This is important: serve static files
app.use(express.static(join(__dirname)));

//get Api to render the frontend page
app.get("/", (req,res) =>{
    //__dirname → absolute path to the folder containing your script.
    //"index.html" → file name.
    //path.join → combines them into the correct absolute path, no matter what OS you’re on.
    res.sendFile(join(__dirname,'index.html'));
});

// // Keep message history for recovery
// let messageId = 0;
// const messages = new Map();

// io.on("connection", (socket) => {
//   console.log("A user connected:", socket.id);

//   // If client is recovering, send missed messages
//   if (!socket.recovered) {
//     console.log("Recovering missed messages...");
//     messages.forEach((msg, id) => {
//       if (id > socket.handshake.auth?.lastMessageId) {
//         socket.emit("chat message", msg);
//       }
//     });
//   }

//   socket.on("chat message", (msg) => {
//     messageId++;
//     messages.set(messageId, msg);

//     // Keep only the last 50 messages
//     if (messages.size > 50) {
//       messages.delete(messageId - 50);
//     }

//     io.emit("chat message", msg);
//   });

//   socket.on("disconnect", () => {
//     console.log("User disconnected:", socket.id);
//   });
// });

io.on("connection",async (socket) => {
    socket.on('chat message',async(msg,clientOffset,callback)=>{
        let res;
        try{
            //store the message in the database
            res = await db.run('INSERT INTO messages (content, client_offset) VALUES (?, ?)',msg,clientOffset);
        }
        catch (error){
            if(error.errno === 19 /* SQLITE_CONSTRAINT*/){
                //the message was already inserted, so we notify the client
                callback();
            }
            else{
                //nothing to do, just let the client retry
            }
            return;
        }
        //include the offset with the message
        io.emit('chat message',msg,res.lastID);
        callback();
    });

    if(!socket.recovered){
        //if the connection state recovery was not successful
        try{
            await db.each('SELECT id, content FROM messages WHERE id > ?',[socket.handshake.auth.serverOffset || 0],
                (_err , row) =>{
                    socket.emit('chat message',row.content,row.id);
                }
            )
            }
        catch (error) { 
            // something went wrong
        }
    }
});

const port = process.env.PORT;

server.listen(port,()=>{
    console.log(`server running on http://localhost:${port}`);
});
}