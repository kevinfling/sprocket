package main

import (
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/kevinfling/sprocket"
)

func main() {
	r := gin.Default()
	engine := sprocket.New(sprocket.WithHubShards(32))

	engine.HandleMessage(func(s *sprocket.Session, msg []byte) {
		roomName, _ := s.Get("room")
		if name, ok := roomName.(string); ok && name != "" {
			engine.Room(name).Broadcast([]byte(s.ID + ": " + string(msg)))
		}
	})

	engine.HandleConnect(func(s *sprocket.Session) {
		roomName := s.Request.URL.Query().Get("room")
		if roomName == "" {
			roomName = "general"
		}
		s.Set("room", roomName)
		engine.Room(roomName).Join(s)
		log.Printf("[%s] joined room %s", s.ID, roomName)
	})

	engine.HandleDisconnect(func(s *sprocket.Session) {
		roomName, _ := s.Get("room")
		if name, ok := roomName.(string); ok {
			engine.Room(name).Leave(s)
		}
	})

	r.GET("/ws", engine.GinHandler())
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(roomsHTML))
	})

	log.Println("Rooms server listening on :8080")
	_ = r.Run(":8080")
}

var roomsHTML = `<!doctype html>
<html>
<head><title>Sprocket Rooms</title></head>
<body>
<h1>Sprocket Rooms</h1>
<p>Room: <input id=room value=general><button onclick=connect()>Connect</button></p>
<div id=chat style="height:300px;border:1px solid #ccc;overflow:auto;padding:8px;"></div>
<input id=msg placeholder=message><button onclick=send()>Send</button>
<script>
let ws;
function connect(){ if(ws) ws.close(); ws = new WebSocket('ws://'+location.host+'/ws?room='+document.getElementById('room').value); ws.onmessage = e => { const d=document.createElement('div'); d.textContent=e.data; document.getElementById('chat').appendChild(d); }; }
function send(){ ws.send(document.getElementById('msg').value); document.getElementById('msg').value=''; }
connect();
</script>
</body>
</html>`
