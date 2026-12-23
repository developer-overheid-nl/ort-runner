package kube

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type request struct {
	method, path, query, contentType, accept, authorization, userAgent, body string
}

// apiServer answers with the given status and body and records each request.
type apiServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests []request
	respond  func(w http.ResponseWriter, r *http.Request)
}

func newAPIServer(t *testing.T, respond func(w http.ResponseWriter, r *http.Request)) *apiServer {
	t.Helper()
	server := &apiServer{respond: respond}
	server.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		server.mu.Lock()
		server.requests = append(server.requests, request{r.Method, r.URL.EscapedPath(), r.URL.RawQuery, r.Header.Get("Content-Type"),
			r.Header.Get("Accept"), r.Header.Get("Authorization"), r.Header.Get("User-Agent"), string(body)})
		server.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		server.respond(w, r)
	}))
	t.Cleanup(server.Close)
	return server
}

func (s *apiServer) last(t *testing.T) request {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.requests) == 0 {
		t.Fatal("no request")
	}
	return s.requests[len(s.requests)-1]
}

func writeToken(t *testing.T, path, token string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func newTestClient(t *testing.T, server *apiServer) (*Client, string) {
	t.Helper()
	tokenFile := filepath.Join(t.TempDir(), "token")
	writeToken(t, tokenFile, "token-1")
	client, err := New(Config{Host: server.URL, TokenFile: tokenFile, UserAgent: "ort-runner/test", HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	return client, tokenFile
}

func echo(code int) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(code)
		_, _ = io.Copy(w, r.Body)
	}
}

func respondJSON(body string) func(w http.ResponseWriter, r *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }
}

func TestCallsUseTheRightMethodPathAndHeaders(t *testing.T) {
	ctx := context.Background()
	podJSON := `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p"}}`
	for _, tc := range []struct {
		name                      string
		call                      func(*Client) error
		respond                   func(w http.ResponseWriter, r *http.Request)
		method, path, query, body string
		contentType               string
	}{
		{name: "get pod", call: func(c *Client) error { _, err := c.GetPod(ctx, "oss", "p"); return err },
			respond: respondJSON(podJSON), method: "GET", path: "/api/v1/namespaces/oss/pods/p"},
		{name: "list pods", call: func(c *Client) error {
			_, err := c.ListPods(ctx, "oss", "batch.kubernetes.io/job-name=j")
			return err
		}, respond: respondJSON(`{"kind":"PodList","apiVersion":"v1","items":[]}`), method: "GET", path: "/api/v1/namespaces/oss/pods",
			query: "labelSelector=batch.kubernetes.io%2Fjob-name%3Dj"},
		{name: "delete pod", call: func(c *Client) error { return c.DeletePod(ctx, "oss", "p") },
			respond: respondJSON(podJSON), method: "DELETE", path: "/api/v1/namespaces/oss/pods/p",
			body: `{"kind":"DeleteOptions","apiVersion":"v1"}`, contentType: "application/json"},
		{name: "get job", call: func(c *Client) error { _, err := c.GetJob(ctx, "oss", "j"); return err },
			respond: respondJSON(`{"kind":"Job","apiVersion":"batch/v1","metadata":{"name":"j"}}`), method: "GET", path: "/apis/batch/v1/namespaces/oss/jobs/j"},
		{name: "create job", call: func(c *Client) error {
			_, err := c.CreateJob(ctx, &Job{ObjectMeta: ObjectMeta{Name: "j", Namespace: "oss"}, Spec: JobSpec{BackoffLimitPerIndex: ptr(int32(0))}})
			return err
		}, respond: echo(http.StatusCreated), method: "POST", path: "/apis/batch/v1/namespaces/oss/jobs", contentType: "application/json",
			// backoffLimitPerIndex 0 is set, so it is sent.
			body: `{"kind":"Job","apiVersion":"batch/v1","metadata":{"name":"j","namespace":"oss"},"spec":{"backoffLimitPerIndex":0,"template":{"metadata":{},"spec":{"containers":null}}},"status":{}}`},
		{name: "get config map", call: func(c *Client) error { _, err := c.GetConfigMap(ctx, "oss", "c"); return err },
			respond: respondJSON(`{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"c"}}`), method: "GET", path: "/api/v1/namespaces/oss/configmaps/c"},
		{name: "create config map", call: func(c *Client) error {
			_, err := c.CreateConfigMap(ctx, &ConfigMap{ObjectMeta: ObjectMeta{Name: "c", Namespace: "oss"}, Immutable: ptr(true), Data: map[string]string{"k": "v"}})
			return err
		}, respond: echo(http.StatusCreated), method: "POST", path: "/api/v1/namespaces/oss/configmaps", contentType: "application/json",
			body: `{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"c","namespace":"oss"},"immutable":true,"data":{"k":"v"}}`},
		{name: "server version", call: func(c *Client) error { _, err := c.ServerVersion(ctx); return err },
			respond: respondJSON(`{"major":"1","minor":"33+","gitVersion":"v1.33.2"}`), method: "GET", path: "/version"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newAPIServer(t, tc.respond)
			client, _ := newTestClient(t, server)
			if err := tc.call(client); err != nil {
				t.Fatal(err)
			}
			got := server.last(t)
			want := request{method: tc.method, path: tc.path, query: tc.query, contentType: tc.contentType, accept: "application/json",
				authorization: "Bearer token-1", userAgent: "ort-runner/test", body: tc.body}
			if got != want {
				t.Fatalf("request\n got: %+v\nwant: %+v", got, want)
			}
		})
	}
}

func TestDecodesObjectsAsTheAPIServerSendsThem(t *testing.T) {
	ctx := context.Background()
	server := newAPIServer(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/apis/batch/v1/namespaces/oss/jobs/j":
			_, _ = io.WriteString(w, `{"kind":"Job","apiVersion":"batch/v1","metadata":{"name":"j","namespace":"oss","uid":"job-uid",
				"resourceVersion":"42","creationTimestamp":"2026-12-22T10:00:00Z","annotations":{"a":"b"},"managedFields":[{"manager":"x"}]},
				"spec":{"completions":2,"backoffLimitPerIndex":0,"template":{"spec":{"containers":[{"name":"scan","resources":{"limits":{"cpu":"2"}}}]}}},
				"status":{"conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","lastTransitionTime":"2026-12-22T11:00:00Z"}],
				"completedIndexes":"0,2-3","failedIndexes":"1","failed":1,"succeeded":3,"uncountedTerminatedPods":{}}}`)
		case "/api/v1/namespaces/oss/pods":
			_, _ = io.WriteString(w, `{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"7"},"items":[{"metadata":{"name":"w-1",
				"annotations":{"batch.kubernetes.io/job-completion-index":"1"},
				"ownerReferences":[{"apiVersion":"batch/v1","kind":"Job","name":"j","uid":"job-uid","controller":true,"blockOwnerDeletion":true}]},
				"spec":{"volumes":[{"name":"output","persistentVolumeClaim":{"claimName":"results"}}],"containers":[{"name":"scan","image":"img",
				"volumeMounts":[{"name":"output","mountPath":"/output","subPathExpr":"$(X)"}]}]},
				"status":{"phase":"Failed","reason":"Evicted","message":"low on storage",
				"initContainerStatuses":[{"name":"init","state":{"terminated":{"exitCode":137,"reason":"OOMKilled"}}}]}}]}`)
		}
	})
	client, _ := newTestClient(t, server)
	job, err := client.GetJob(ctx, "oss", "j")
	if err != nil {
		t.Fatal(err)
	}
	if job.UID != "job-uid" || !job.CreationTimestamp.Equal(time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)) || *job.Spec.Completions != 2 ||
		*job.Spec.BackoffLimitPerIndex != 0 || job.Status.CompletedIndexes != "0,2-3" || *job.Status.FailedIndexes != "1" ||
		job.Status.Conditions[0].Type != JobFailed || job.Status.Conditions[0].Status != ConditionTrue ||
		job.Status.Conditions[0].Reason != JobReasonBackoffLimitExceeded || job.Spec.Template.Spec.Containers[0].Resources.Limits[ResourceCPU] != "2" {
		t.Fatalf("job=%+v", job)
	}
	pods, err := client.ListPods(ctx, "oss", "")
	if err != nil {
		t.Fatal(err)
	}
	pod := pods.Items[0]
	if !IsControlledBy(pod.ObjectMeta, job.ObjectMeta) || pod.Annotations[JobCompletionIndexAnnotation] != "1" || pod.Status.Phase != PodFailed ||
		pod.Status.Reason != "Evicted" || pod.Status.InitContainerStatuses[0].State.Terminated.ExitCode != 137 ||
		pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != "results" || pod.Spec.Containers[0].VolumeMounts[0].SubPathExpr != "$(X)" {
		t.Fatalf("pod=%+v", pod)
	}
	if server.last(t).query != "" {
		t.Fatalf("list without selector sent %q", server.last(t).query)
	}
}

func TestErrorsMapToStatusReasons(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name          string
		code          int
		body          string
		create        bool
		notFound      bool
		alreadyExists bool
		reason        string
		message       string
	}{
		{name: "not found", code: 404, body: `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"jobs.batch \"j\" not found","reason":"NotFound","code":404}`,
			notFound: true, reason: ReasonNotFound, message: `jobs.batch "j" not found`},
		{name: "already exists", code: 409, create: true, body: `{"kind":"Status","status":"Failure","message":"jobs.batch \"j\" already exists","reason":"AlreadyExists","code":409}`,
			alreadyExists: true, reason: ReasonAlreadyExists, message: `jobs.batch "j" already exists`},
		{name: "conflict on create", code: 409, create: true, body: `{"kind":"Status","status":"Failure","message":"conflict","reason":"Conflict","code":409}`,
			reason: ReasonConflict, message: "conflict"},
		{name: "404 without status", code: 404, body: `404 page not found`, notFound: true, reason: ReasonNotFound},
		{name: "409 on create without status", code: 409, create: true, body: ``, alreadyExists: true, reason: ReasonAlreadyExists},
		{name: "409 on get without status", code: 409, body: ``, reason: ReasonConflict},
		{name: "forbidden", code: 403, body: `{"kind":"Status","message":"pods is forbidden","reason":"Forbidden","code":403}`, reason: "Forbidden", message: "pods is forbidden"},
		{name: "unavailable", code: 503, body: `upstream down`, reason: "ServiceUnavailable"},
		{name: "internal", code: 500, body: `{"kind":"Status","message":"etcd timeout","code":500}`, reason: "InternalError", message: "etcd timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := newAPIServer(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.code)
				_, _ = io.WriteString(w, tc.body)
			})
			client, _ := newTestClient(t, server)
			var err error
			if tc.create {
				_, err = client.CreateJob(ctx, &Job{ObjectMeta: ObjectMeta{Name: "j", Namespace: "oss"}})
			} else {
				_, err = client.GetJob(ctx, "oss", "j")
			}
			var status *StatusError
			if !errors.As(err, &status) || status.Code != tc.code || status.Reason != tc.reason {
				t.Fatalf("err=%#v", err)
			}
			if IsNotFound(err) != tc.notFound || IsAlreadyExists(err) != tc.alreadyExists {
				t.Fatalf("notFound=%t alreadyExists=%t", IsNotFound(err), IsAlreadyExists(err))
			}
			if tc.message != "" && err.Error() != tc.message {
				t.Fatalf("message=%q", err.Error())
			}
			if tc.message == "" && !strings.Contains(err.Error(), "answered") {
				t.Fatalf("message=%q", err.Error())
			}
		})
	}
	if IsNotFound(errors.New("other")) || IsNotFound(nil) || IsAlreadyExists(nil) {
		t.Fatal("non-API error matched")
	}
}

func TestTokenIsReadAgainBeforeEveryRequest(t *testing.T) {
	server := newAPIServer(t, respondJSON(`{"metadata":{"name":"p"}}`))
	client, tokenFile := newTestClient(t, server)
	ctx := context.Background()
	if _, err := client.GetPod(ctx, "oss", "p"); err != nil {
		t.Fatal(err)
	}
	if got := server.last(t).authorization; got != "Bearer token-1" {
		t.Fatalf("authorization=%q", got)
	}
	// The kubelet replaced the projected token.
	writeToken(t, tokenFile, "token-2")
	if _, err := client.GetPod(ctx, "oss", "p"); err != nil {
		t.Fatal(err)
	}
	if got := server.last(t).authorization; got != "Bearer token-2" {
		t.Fatalf("authorization after rotation=%q", got)
	}
	// While the file is briefly missing, the last token is used.
	if err := os.Remove(tokenFile); err != nil {
		t.Fatal(err)
	}
	if _, err := client.GetPod(ctx, "oss", "p"); err != nil {
		t.Fatal(err)
	}
	if got := server.last(t).authorization; got != "Bearer token-2" {
		t.Fatalf("authorization without file=%q", got)
	}
}

func TestNewRequiresAReadableToken(t *testing.T) {
	if _, err := New(Config{Host: "https://127.0.0.1:1", TokenFile: filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Fatal("missing token accepted")
	}
	empty := filepath.Join(t.TempDir(), "token")
	writeToken(t, empty, " ")
	if _, err := New(Config{Host: "https://127.0.0.1:1", TokenFile: empty}); err == nil {
		t.Fatal("empty token accepted")
	}
	for _, host := range []string{"", "127.0.0.1:443", "ftp://host", "https://"} {
		if _, err := New(Config{Host: host}); err == nil {
			t.Fatalf("host %q accepted", host)
		}
	}
}

func TestRetriesWhenTheServerAsksTo(t *testing.T) {
	var calls int
	server := newAPIServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls <= 2 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"kind":"Status","reason":"TooManyRequests","code":429}`)
			return
		}
		echo(http.StatusCreated)(w, r)
	})
	client, _ := newTestClient(t, server)
	if _, err := client.CreateConfigMap(context.Background(), &ConfigMap{ObjectMeta: ObjectMeta{Name: "c", Namespace: "oss"}}); err != nil {
		t.Fatal(err)
	}
	if calls != 3 {
		t.Fatalf("calls=%d", calls)
	}
	for _, request := range server.requests {
		if !strings.Contains(request.body, `"name":"c"`) {
			t.Fatalf("retry lost the body: %+v", request)
		}
	}
}

func TestNoRetryWithoutRetryAfter(t *testing.T) {
	var calls int
	server := newAPIServer(t, func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	client, _ := newTestClient(t, server)
	if _, err := client.GetJob(context.Background(), "oss", "j"); err == nil || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestRetryStopsWithTheContext(t *testing.T) {
	server := newAPIServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	client, _ := newTestClient(t, server)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := client.GetJob(ctx, "oss", "j"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err=%v", err)
	}
}

func TestRefusesEmptyNamespaceOrName(t *testing.T) {
	server := newAPIServer(t, respondJSON(`{}`))
	client, _ := newTestClient(t, server)
	ctx := context.Background()
	if _, err := client.GetPod(ctx, "oss", ""); err == nil {
		t.Fatal("empty name accepted")
	}
	if err := client.DeletePod(ctx, "", "p"); err == nil {
		t.Fatal("empty namespace accepted")
	}
	if _, err := client.CreateJob(ctx, &Job{ObjectMeta: ObjectMeta{Name: "j"}}); err == nil {
		t.Fatal("job without namespace accepted")
	}
	if len(server.requests) != 0 {
		t.Fatalf("requests=%+v", server.requests)
	}
}

func TestInClusterConfig(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	if _, err := InClusterConfig("ua"); !errors.Is(err, ErrNotInCluster) {
		t.Fatalf("err=%v", err)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "fd00::1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")
	cfg, err := InClusterConfig("ua")
	if err != nil {
		t.Fatal(err)
	}
	want := Config{Host: "https://[fd00::1]:443", TokenFile: "/var/run/secrets/kubernetes.io/serviceaccount/token",
		CAFile: "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt", UserAgent: "ua"}
	if cfg.Host != want.Host || cfg.TokenFile != want.TokenFile || cfg.CAFile != want.CAFile || cfg.UserAgent != want.UserAgent {
		t.Fatalf("config=%+v", cfg)
	}
}

func TestVerifiesTheServerWithTheClusterCA(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"major":"1","minor":"34","gitVersion":"v1.34.0"}`)
	}))
	defer server.Close()
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(caFile, certificate, 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := New(Config{Host: server.URL, CAFile: caFile})
	if err != nil {
		t.Fatal(err)
	}
	info, err := client.ServerVersion(context.Background())
	if err != nil || info.Minor != "34" {
		t.Fatalf("info=%+v err=%v", info, err)
	}
	// Without the cluster CA the certificate is not trusted.
	otherCA := filepath.Join(dir, "other.crt")
	if err := os.WriteFile(otherCA, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Host: server.URL, CAFile: otherCA}); err == nil {
		t.Fatal("CA file without certificates accepted")
	}
	untrusted, err := New(Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := untrusted.ServerVersion(context.Background()); err == nil {
		t.Fatal("untrusted certificate accepted")
	}
}

func TestQuantitiesParseLikeApimachinery(t *testing.T) {
	// testdata/quantities.json holds what resource.ParseQuantity of
	// k8s.io/apimachinery v0.37.4 returned: null for an error, else String()
	// (the form client-go sends) and the sign.
	data, err := os.ReadFile(filepath.Join("testdata", "quantities.json"))
	if err != nil {
		t.Fatal(err)
	}
	var table map[string]*struct {
		Canonical string `json:"canonical"`
		Sign      int    `json:"sign"`
	}
	if err := json.Unmarshal(data, &table); err != nil {
		t.Fatal(err)
	}
	for input, want := range table {
		quantity, err := ParseQuantity(input)
		if want == nil {
			if err == nil {
				t.Errorf("%q accepted", input)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q rejected: %v", input, err)
			continue
		}
		if quantity.String() != want.Canonical || quantity.Sign() != want.Sign || Quantity(input).Sign() != want.Sign {
			t.Errorf("%q: got %q sign=%d, want %q sign=%d", input, quantity, quantity.Sign(), want.Canonical, want.Sign)
		}
	}
	if Quantity("many").Sign() != 0 {
		t.Error("invalid quantity has a sign")
	}
}

func TestIsControlledBy(t *testing.T) {
	owner := ObjectMeta{UID: "a"}
	for _, tc := range []struct {
		references []OwnerReference
		want       bool
	}{
		{[]OwnerReference{{UID: "a", Controller: ptr(true)}}, true},
		{[]OwnerReference{{UID: "a"}}, false},
		{[]OwnerReference{{UID: "a", Controller: ptr(false)}}, false},
		{[]OwnerReference{{UID: "b", Controller: ptr(true)}, {UID: "a"}}, false},
		{nil, false},
	} {
		if got := IsControlledBy(ObjectMeta{OwnerReferences: tc.references}, owner); got != tc.want {
			t.Errorf("references=%+v got %t", tc.references, got)
		}
	}
}

func ptr[T any](value T) *T { return &value }
