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
	engine := sprocket.New()

	room := engine.Room("stream")

	engine.HandleConnect(func(s *sprocket.Session) {
		room.Join(s)
		_ = s.Write([]byte(`{"event":"connected","id":"` + s.ID + `"}`))
	})

	engine.HandleDisconnect(func(s *sprocket.Session) {
		room.Leave(s)
	})

	go func() {
		t := time.NewTicker(2 * time.Second)
		defer t.Stop()
		for range t.C {
			room.Broadcast([]byte(`{"event":"heartbeat","time":"` + time.Now().Format(time.RFC3339) + `"}`))
		}
	}()

	r.GET("/ws", engine.GinHandler())
	r.GET("/", func(c *gin.Context) {
		c.Data(http.StatusOK, "text/html; charset=utf-8", []byte(streamHTML))
	})

	log.Println("Streaming server listening on :8080")
	_ = r.Run(":8080")
}

var streamHTML = `<!doctype html>
<html>
<head><title>Sprocket Stream</title></head>
<body>
<h1>Streaming Events</h1>
<div id=events></div>
<script>
const ws = new WebSocket('ws://'+location.host+'/ws');
ws.onmessage = e => {
  const d = document.createElement('div');
  d.textContent = new Date().toLocaleTimeString() + ' ' + e.data;
  document.getElementById('events').prepend(d);
};
</script>
</body>
</html>`
