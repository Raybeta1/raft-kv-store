// Command rafttrace exports one client-side span per kvctl invocation.
package main

import (
 "bytes"
 "context"
 "crypto/rand"
 "encoding/hex"
 "encoding/json"
 "errors"
 "flag"
 "fmt"
 "io"
 "net/http"
 "net/url"
 "os"
 "os/exec"
 "strconv"
 "strings"
 "time"
)

func id(n int) (string, error) {
 b := make([]byte, n)
 if _, err := rand.Read(b); err != nil { return "", err }
 return hex.EncodeToString(b), nil
}

func endpoint(base string) (string, error) {
 u, err := url.Parse(base)
 if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" { return "", errors.New("endpoint must be an HTTP(S) base URL without credentials, query or fragment") }
 if u.Scheme == "http" && u.Hostname() != "localhost" && u.Hostname() != "127.0.0.1" && u.Hostname() != "::1" && os.Getenv("SIGNOZ_INGESTION_KEY") != "" { return "", errors.New("use HTTPS with an ingestion key") }
 u.Path = strings.TrimRight(u.Path, "/") + "/v1/traces"
 return u.String(), nil
}

type obj = map[string]any

func attr(k, v string) obj { return obj{"key": k, "value": obj{"stringValue": v}} }

func payload(operation string, start, end time.Time, code int) ([]byte, error) {
 trace, err := id(16); if err != nil { return nil, err }
 span, err := id(8); if err != nil { return nil, err }
 status := 1; if code != 0 { status = 2 }
 return json.Marshal(obj{"resourceSpans": []obj{{
  "resource": obj{"attributes": []obj{attr("service.name", "raft-kv-client")}},
  "scopeSpans": []obj{{"scope": obj{"name": "rafttrace"}, "spans": []obj{{
   "traceId": trace, "spanId": span, "name": "kvctl."+operation, "kind": 3,
   "startTimeUnixNano": strconv.FormatInt(start.UnixNano(),10), "endTimeUnixNano": strconv.FormatInt(end.UnixNano(),10),
   "attributes": []obj{attr("kv.operation",operation), {"key":"process.exit.code","value":obj{"intValue":strconv.Itoa(code)}}},
   "status": obj{"code":status},
  }}}},
 }}})
}

func export(ctx context.Context, target, key string, body []byte) error {
 req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body)); if err != nil { return err }
 req.Header.Set("Content-Type","application/json")
 if key != "" { req.Header.Set("signoz-ingestion-key",key) }
 client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
 res, err := client.Do(req); if err != nil { return err }; defer res.Body.Close()
 if res.StatusCode != 200 { return fmt.Errorf("collector HTTP %d",res.StatusCode) }
 var reply struct { PartialSuccess struct { RejectedSpans json.RawMessage; ErrorMessage string } }
 if err := json.NewDecoder(io.LimitReader(res.Body, 65536)).Decode(&reply); err != nil { return fmt.Errorf("invalid OTLP response: %w",err) }
 n := strings.Trim(string(reply.PartialSuccess.RejectedSpans), "\"")
 if n != "" && n != "0" && n != "null" { return errors.New("collector rejected spans") }
 if reply.PartialSuccess.ErrorMessage != "" { return errors.New("collector returned a partial-success warning") }
 return nil
}

func main() {
 base := flag.String("endpoint", "http://localhost:4318", "OTLP HTTP base URL")
 bin := flag.String("bin", "kvctl", "path to kvctl")
 op := flag.String("op", "get", "get, put, append or delete")
 timeout := flag.Duration("timeout", 15*time.Second, "command timeout")
 flag.Parse()
 switch *op { case "get","put","append","delete": default: fmt.Fprintln(os.Stderr,"invalid operation"); os.Exit(2) }
 target, err := endpoint(*base); if err != nil { fmt.Fprintln(os.Stderr,err); os.Exit(2) }
 ctx, cancel := context.WithTimeout(context.Background(), *timeout)
 start := time.Now()
 cmd := exec.CommandContext(ctx,*bin,flag.Args()...); cmd.Stdout=os.Stdout; cmd.Stderr=os.Stderr
 err = cmd.Run(); end := time.Now(); cancel()
 code := 0; if err != nil { code=1; var e *exec.ExitError; if errors.As(err,&e) && e.ExitCode()>0 { code=e.ExitCode() } }
 body, err := payload(*op,start,end,code)
 if err == nil { ec, stop := context.WithTimeout(context.Background(), 5*time.Second); err=export(ec,target,os.Getenv("SIGNOZ_INGESTION_KEY"),body); stop() }
 if err != nil { fmt.Fprintln(os.Stderr,"telemetry export failed:",err) } else { fmt.Fprintln(os.Stderr,"collector accepted span") }
 if code != 0 { os.Exit(code) }; if err != nil { os.Exit(3) }
}
