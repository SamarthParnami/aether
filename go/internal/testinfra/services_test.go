package testinfra

import (
	"bufio"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

// The configured services are the real thing, not merely an open port: DynamoDB Local answers a
// DynamoDB API call and Redis answers PING. Runs wherever the integration suite runs (CI's service
// containers, scripts/dev-services.sh locally) and skips otherwise, like every integration test.
func TestConfiguredServicesSpeakTheirProtocol(t *testing.T) {
	t.Run("dynamodb", func(t *testing.T) {
		ep := DynamoDBEndpoint(t)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ep, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
		req.Header.Set("Content-Type", "application/x-amz-json-1.0")
		// DynamoDB Local reads the access key and region from the credential scope and never checks
		// the signature, so a fixed header is enough for a read-only call.
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 "+
			"Credential=testinfra/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host, Signature=0")
		resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
		if err != nil {
			t.Fatalf("ListTables against %s: %v", ep, err)
		}
		defer resp.Body.Close()
		var out struct{ TableNames *[]string }
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || resp.StatusCode != http.StatusOK ||
			out.TableNames == nil {
			t.Fatalf("ListTables against %s: status %d, decode err %v, TableNames %v — not DynamoDB?",
				ep, resp.StatusCode, err, out.TableNames)
		}
	})

	t.Run("redis", func(t *testing.T) {
		addr := RedisAddr(t)
		c, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := c.Write([]byte("PING\r\n")); err != nil {
			t.Fatal(err)
		}
		line, err := bufio.NewReader(c).ReadString('\n')
		if err != nil || line != "+PONG\r\n" {
			t.Fatalf("PING %s: got %q, err %v — not Redis?", addr, line, err)
		}
	})
}
