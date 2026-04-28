package main

import (
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/kevinfling/sprocket"
)

func main() {
	r := gin.Default()

	engine := sprocket.New(
		sprocket.WithHubShards(64),
		sprocket.WithMessageBufferSize(512),
	)

	lobby := engine.Room("lobby")

	engine.HandleConnect(func(s *sprocket.Session) {
		lobby.Join(s)
		lobby.Broadcast([]byte("[system] " + s.ID + " joined"))
		log.Printf("[%s] joined lobby", s.ID)
	})

	engine.HandleDisconnect(func(s *sprocket.Session) {
		lobby.Leave(s)
		lobby.Broadcast([]byte("[system] " + s.ID + " left"))
	})

	engine.HandleMessage(func(s *sprocket.Session, msg []byte) {
		lobby.Broadcast([]byte("[" + s.ID + "] " + string(msg)))
	})

	r.GET("/ws", engine.GinHandler())
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(chatHTML))
	})

	log.Println("Chat server listening on :8080")
	_ = r.Run(":8080")
}

var chatHTML = `<!doctype html>
<html>
<head><title>Sprocket Chat</title><style>body{font-family:sans-serif;max-width:600px;margin:auto;}#chat{height:400px;border:1px solid #ccc;overflow:auto;padding:8px;margin-bottom:8px;}input{width:80%;}</style></head>
<body>
<h1>Sprocket Chat</h1>
<div id=chat></div>
<input id=msg placeholder=message autofocus><button onclick=send()>Send</button>
<script>
const ws = new WebSocket('ws://'+location.host+'/ws');
ws.onmessage = e => { const d=document.createElement('div'); d.textContent=e.data; document.getElementById('chat').appendChild(d); document.getElementById('chat').scrollTop=1e9; };
function send(){ ws.send(document.getElementById('msg').value); document.getElementById('msg').value=''; }
document.getElementById('msg').addEventListener('keydown', e => { if(e.key==='Enter') send(); });
</script>
</body>
</html>`
