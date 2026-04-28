package main

import (
	"log"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kevinfling/sprocket"
)

func main() {
	r := gin.Default()
	engine := sprocket.New(
		sprocket.WithHubShards(128),
		sprocket.WithBroadcastBatchSize(256),
	)

	engine.HandleConnect(func(s *sprocket.Session) {
		log.Printf("[%s] connected (total: %d)", s.ID, engine.SessionCount())
	})

	engine.HandleDisconnect(func(s *sprocket.Session) {
		log.Printf("[%s] disconnected (total: %d)", s.ID, engine.SessionCount())
	})

	engine.HandleMessage(func(s *sprocket.Session, msg []byte) {
		// Broadcast to everyone except sender.
		_ = engine.BroadcastFilter(msg, func(ss *sprocket.Session) bool {
			return ss.ID != s.ID
		})
	})

	// Periodic server broadcast.
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		i := 0
		for range t.C {
			i++
			_ = engine.Broadcast([]byte("server tick " + string(rune('0'+i%10))))
		}
	}()

	r.GET("/ws", engine.GinHandler())
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(broadcastHTML))
	})

	log.Println("Broadcast server listening on :8080")
	_ = r.Run(":8080")
}

var broadcastHTML = `<!doctype html>
<html>
<head><title>Sprocket Broadcast</title></head>
<body>
<h1>Broadcast Demo</h1>
<input id=msg placeholder=message><button onclick=send()>Broadcast</button>
<div id=log></div>
<script>
const ws = new WebSocket('ws://'+location.host+'/ws');
ws.onmessage = e => { const d=document.createElement('div'); d.textContent=e.data; document.getElementById('log').prepend(d); };
function send(){ ws.send(document.getElementById('msg').value); document.getElementById('msg').value=''; }
</script>
</body>
</html>`
