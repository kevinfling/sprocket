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
		sprocket.WithPingPeriod(30*time.Second),
		sprocket.WithPongWait(60*time.Second),
	)

	engine.HandleConnect(func(s *sprocket.Session) {
		log.Printf("[%s] connected from %s", s.ID, s.Request.RemoteAddr)
	})

	engine.HandleDisconnect(func(s *sprocket.Session) {
		log.Printf("[%s] disconnected", s.ID)
	})

	engine.HandleMessage(func(s *sprocket.Session, msg []byte) {
		_ = s.Write(msg)
	})

	engine.HandleError(func(s *sprocket.Session, err error) {
		log.Printf("[%s] error: %v", s.ID, err)
	})

	r.GET("/ws", engine.GinHandler())
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(indexHTML))
	})

	log.Println("Echo server listening on :8080")
	_ = r.Run(":8080")
}

var indexHTML = `<!doctype html>
<html>
<head><title>Sprocket Echo</title></head>
<body>
<h1>Sprocket Echo</h1>
<input id=msg placeholder=message><button onclick=send()>Send</button>
<ul id=log></ul>
<script>
const ws = new WebSocket('ws://'+location.host+'/ws');
ws.onmessage = e => { const li=document.createElement('li'); li.textContent=e.data; document.getElementById('log').appendChild(li); };
function send(){ ws.send(document.getElementById('msg').value); document.getElementById('msg').value=''; }
</script>
</body>
</html>`
