package main
import ("context";"encoding/json";"net/http";"net/http/httptest";"strings";"testing";"time")
func TestEndpoint(t *testing.T) {
 t.Setenv("SIGNOZ_INGESTION_KEY","secret")
 for _, bad := range []string{"ftp://x","http://remote","https://user:pass@x","https://x?q=1"} { if _,err:=endpoint(bad);err==nil {t.Errorf("accepted %s",bad)} }
 got,err:=endpoint("http://localhost:4318/");if err!=nil||got!="http://localhost:4318/v1/traces"{t.Fatalf("%s %v",got,err)}
}
func TestPayload(t *testing.T){
 now:=time.Now();b,err:=payload("put",now,now.Add(time.Millisecond),7);if err!=nil{t.Fatal(err)}
 var data struct {ResourceSpans []struct{ScopeSpans []struct{Spans []struct{TraceID,SpanID,Name string;Status struct{Code int}}}}}
 if err:=json.Unmarshal(b,&data);err!=nil{t.Fatal(err)}
 s:=data.ResourceSpans[0].ScopeSpans[0].Spans[0];if len(s.TraceID)!=32||len(s.SpanID)!=16||s.Name!="kvctl.put"||s.Status.Code!=2{t.Fatalf("bad span: %+v",s)}
}
func TestExport(t *testing.T){
 for _,tc:=range []struct{name string;status int;body string;ok bool}{{"accepted",200,"{}",true},{"unauthorized",401,"{}",false},{"throttled",429,"{}",false},{"partial",200,`{"partialSuccess":{"rejectedSpans":"1"}}`,false},{"invalid",200,"not json",false},{"redirect",302,"{}",false}} {
 t.Run(tc.name,func(t *testing.T){
 server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){if r.Method!="POST"||r.URL.Path!="/v1/traces"||r.Header.Get("signoz-ingestion-key")!="secret"||r.Header.Get("Content-Type")!="application/json"{t.Error("bad request")};w.WriteHeader(tc.status);_,_=w.Write([]byte(tc.body))}));defer server.Close()
 err:=export(context.Background(),server.URL+"/v1/traces","secret",[]byte("{}"));if (err==nil)!=tc.ok{t.Fatalf("unexpected %v",err)};if err!=nil&&strings.Contains(err.Error(),"secret"){t.Fatal("key leaked")}
 })
 }
}
