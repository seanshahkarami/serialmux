// serialmux: a line-oriented serial <-> TCP multiplexer.
//
//   - Opens one serial device.
//   - Fans out device output to every connected TCP client, one line at a time.
//   - Buffers each client's input until a newline, then writes the whole line to
//     the device as a single atomic write. A single writer goroutine serializes
//     all client input, so concurrent writers can never interleave mid-line.
//
// Example:
//
//	./serialmux -dev /dev/ttyUSB0 -baud 115200 -addr :4000
//	nc localhost 4000   # in as many terminals as you like
package main

import (
	"bufio"
	"flag"
	"log"
	"net"
	"os"
	"os/exec"
	"runtime"
	"sync"
)

// debug, when set via -debug, logs every line that crosses the mux: serial
// output and each client line just before it is broadcast.
var debug bool

type client struct {
	conn net.Conn
	out  chan []byte // buffered per-client outbound queue
}

type hub struct {
	mu      sync.Mutex
	clients map[*client]struct{}
}

func newHub() *hub {
	return &hub{clients: make(map[*client]struct{})}
}

func (h *hub) add(c *client) {
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
}

func (h *hub) remove(c *client) {
	h.mu.Lock()
	if _, ok := h.clients[c]; ok {
		delete(h.clients, c)
		close(c.out)
	}
	h.mu.Unlock()
}

// broadcast sends a complete line to every client. A slow client's queue may
// fill; rather than stall the serial reader (and thus every other client, the
// classic ser2net flow-control coupling), we drop for that one client only.
func (h *hub) broadcast(line []byte) {
	h.mu.Lock()
	for c := range h.clients {
		select {
		case c.out <- line:
		default: // slow client: drop this line for them
		}
	}
	h.mu.Unlock()
}

// configurePort puts the tty into raw 8N1 mode at the given baud via stty.
func configurePort(dev, baud string) error {
	sttyFlag := "-F" // Linux
	if runtime.GOOS == "darwin" {
		sttyFlag = "-f" // BSD/macOS
	}
	cmd := exec.Command("stty", sttyFlag, dev, baud, "raw", "-echo", "cs8", "-cstopb", "-parenb")
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// splitLines returns a copy of one line with a trailing eol appended. bufio's
// Scanner reuses its buffer, so we must copy before handing the slice off.
func withEOL(b, eol []byte) []byte {
	line := make([]byte, 0, len(b)+len(eol))
	line = append(line, b...)
	line = append(line, eol...)
	return line
}

func serialReader(port *os.File, h *hub) {
	sc := bufio.NewScanner(port)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		if debug {
			log.Printf("serial> %s", sc.Bytes())
		}
		h.broadcast(withEOL(sc.Bytes(), []byte{'\r', '\n'}))
	}
	if err := sc.Err(); err != nil {
		log.Fatalf("serial read: %v", err)
	}
	log.Fatal("serial port closed (EOF)")
}

// serialWriter is the single point that touches the port for writes, so every
// client line is emitted whole and never interleaved with another's.
func serialWriter(port *os.File, in <-chan []byte) {
	for line := range in {
		if _, err := port.Write(line); err != nil {
			log.Fatalf("serial write: %v", err)
		}
	}
}

func handleClient(conn net.Conn, h *hub, toSerial chan<- []byte, eol []byte) {
	c := &client{conn: conn, out: make(chan []byte, 256)}
	h.add(c)
	log.Printf("client connected: %s", conn.RemoteAddr())

	// Per-client writer: drains its queue to the socket.
	go func() {
		// If we stop being able to write output back to the client, we shutdown the
		// entire connection just to avoid being in a half operating state. This should
		// generally never happen... but we do just in case.
		defer conn.Close()
		w := bufio.NewWriter(conn)
		for line := range c.out {
			if _, err := w.Write(line); err != nil {
				return
			}
			if err := w.Flush(); err != nil {
				return
			}
		}
	}()

	// Read client input line by line; each complete line -> serial writer.
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		if debug {
			log.Printf("client %s> %s", conn.RemoteAddr(), sc.Bytes())
		}
		toSerial <- withEOL(sc.Bytes(), eol)
	}

	h.remove(c)
	conn.Close()
	log.Printf("client disconnected: %s", conn.RemoteAddr())
}

func main() {
	dev := flag.String("dev", "/dev/ttyUSB0", "serial device path")
	baud := flag.String("baud", "115200", "baud rate")
	listen := flag.String("addr", ":4000", "TCP listen address")
	crlf := flag.Bool("crlf", false, "send \\r\\n to the device instead of \\n")
	dbg := flag.Bool("debug", false, "log every serial and client line")
	flag.Parse()
	debug = *dbg

	serialEOL := []byte{'\n'}
	if *crlf {
		serialEOL = []byte{'\r', '\n'}
	}

	if err := configurePort(*dev, *baud); err != nil {
		log.Fatalf("configure %s: %v", *dev, err)
	}
	port, err := os.OpenFile(*dev, os.O_RDWR, 0)
	if err != nil {
		log.Fatalf("open %s: %v", *dev, err)
	}
	defer port.Close()

	h := newHub()
	toSerial := make(chan []byte, 1024)
	go serialReader(port, h)
	go serialWriter(port, toSerial)

	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("listen %s: %v", *listen, err)
	}
	log.Printf("serialmux: %s @ %s baud <-> %s", *dev, *baud, *listen)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("accept: %v", err)
			continue
		}
		go handleClient(conn, h, toSerial, serialEOL)
	}
}
