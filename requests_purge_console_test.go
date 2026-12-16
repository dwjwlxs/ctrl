package ctrl

// Wire-contract tests for the webui Cache Purge console (webui/purge.js).
// They pin the exact JSON shape the browser publishes, so a regression in
// either side (base64 Data, {{CTRL_DATA}} placeholder, webUI reply routing)
// fails CI without needing a browser.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// purgeConsoleMessage builds the message exactly as webui/purge.js does:
// JSON body -> base64 string in "data", literal {{CTRL_DATA}} inside double
// quotes in the curl script, reply routed to <fromNode>.webUI.
func purgeConsoleMessage(node, apiURL string, body []byte, reqID string) map[string]any {
	script := fmt.Sprintf(`curl -sS -m 30 -w '\n%%{http_code}' -X POST -H 'content-type: application/json' --data "{{CTRL_DATA}}" '%s'`, apiURL)
	return map[string]any{
		"toNodes":                 []string{node},
		"useDetectedShell":        false,
		"method":                  "cliCommand",
		"methodArgs":              []string{"/bin/bash", "-c", script},
		"data":                    body, // []byte marshals to base64, like btoa() in purge.js
		"methodTimeout":           35,
		"fromNode":                "console",
		"replyMethod":             "webUI",
		"replyMethodInstructions": []string{"purgeResult", reqID, node},
		"ACKTimeout":              0,
	}
}

// TestPurgeConsoleWireContract publishes the browser-shaped JSON message on
// the node's cliCommand subject (not the internal channel), so the full
// deserialize -> env injection -> curl -> webUI reply path is exercised.
func TestPurgeConsoleWireContract(t *testing.T) {
	var gotBody []byte
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		w.Write([]byte(`{"purged":3}`))
	}))
	defer api.Close()

	nc, err := nats.Connect("nats://127.0.0.1:42222")
	if err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	defer nc.Close()

	replyCh := make(chan Message, 1)
	sub, err := nc.Subscribe("console.webUI", func(m *nats.Msg) {
		var msg Message
		if err := json.Unmarshal(m.Data, &msg); err != nil {
			// Replies are cbor+zstd on the wire; use the server decoder.
			var derr error
			msg, derr = tstSrv.messageDeserializeAndUncompress(m.Data)
			if derr != nil {
				t.Errorf("reply decode: %v", derr)
				return
			}
		}
		replyCh <- msg
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()
	nc.Flush()

	reqID := "testreq1"
	body := []byte(`{"strategy":"all"}`)
	wire, err := json.Marshal(purgeConsoleMessage("central", api.URL, body, reqID))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := nc.Publish("central.cliCommand", wire); err != nil {
		t.Fatalf("publish: %v", err)
	}
	nc.Flush()

	select {
	case msg := <-replyCh:
		if len(msg.MethodInstructions) != 3 ||
			msg.MethodInstructions[0] != "purgeResult" ||
			msg.MethodInstructions[1] != reqID ||
			msg.MethodInstructions[2] != "central" {
			t.Fatalf("reply instructions = %v, want [purgeResult %s central]", msg.MethodInstructions, reqID)
		}
		out := string(msg.Data)
		lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
		code := lines[len(lines)-1]
		if code != "200" {
			t.Fatalf("curl status line = %q, want 200 (out=%q)", code, out)
		}
		if !strings.Contains(out, `{"purged":3}`) {
			t.Fatalf("reply body missing purged JSON: %q", out)
		}
		if string(gotBody) != string(body) {
			t.Fatalf("API received body %q, want %q (env injection broken)", gotBody, body)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("no webUI reply within 15s")
	}
}

// TestPurgeConsoleDataMustBeBase64 pins the Message.Data wire type: a JSON
// object (what JSON.stringify(Uint8Array) produces) must NOT be accepted as
// a valid message — this was the bug that killed agents via log.Fatalf.
func TestPurgeConsoleDataMustBeBase64(t *testing.T) {
	bad := `{"toNode":"central","method":"cliCommand","data":{"0":123,"1":34}}`
	var msg Message
	if err := json.Unmarshal([]byte(bad), &msg); err == nil {
		t.Fatal("object-shaped data unmarshalled into []byte; wire contract changed")
	}
	good := `{"toNode":"central","method":"cliCommand","data":"e30="}`
	if err := json.Unmarshal([]byte(good), &msg); err != nil {
		t.Fatalf("base64 data rejected: %v", err)
	}
	if string(msg.Data) != "{}" {
		t.Fatalf("data = %q, want {}", msg.Data)
	}
}
