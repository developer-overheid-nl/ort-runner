package orchestration

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/developer-overheid-nl/ort-runner/internal/kube"
	"github.com/developer-overheid-nl/ort-runner/internal/register"
)

// testdata/golden-*.json are the request bodies client-go v0.37.4 (with
// ContentType application/json) sent to create the ConfigMaps and Job built
// from testWorkerResources ("a") and goldenVariant ("b"); goldenHashes are the
// spec hashes it computed. client-go sent quantities in canonical form, so the
// comparison below uses canonical quantities: then every byte matches.
var goldenHashes = map[string]string{
	"a": "37944f4b73c194f4922a1ab11e674ed1ba6027d34a4dc24d16e12e53ac8dcafb",
	"b": "52b02bb2be913274f17c9f22572854a7c5b8c2bcf8292d230173de53aa14d4fa",
}

// goldenVariant uses every optional file, several manifest chunks, a later
// round and a batch ID that is too long for a label.
func goldenVariant(t *testing.T) WorkerResources {
	t.Helper()
	var repositories []register.Repository
	for i := range 40 {
		repositories = append(repositories, register.Repository{ID: "xxx" + string(rune('a'+i%26)) + string(rune('a'+i/26)), URL: "https://example.test/r.git"})
	}
	manifest, err := NewManifest("a-very-long-batch-identifier-that-is-longer-than-sixty-three-characters-for-sure", repositories)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := EncodeManifest(manifest, 1024)
	if err != nil {
		t.Fatal(err)
	}
	return WorkerResources{
		Image: "ghcr.io/example/ort-runner:abc", BatchID: manifest.BatchID, RepositoryCount: len(repositories),
		Rules: []byte("rules"), RulesManifest: []byte("rules: []\n"), ORTConfig: []byte("ort:\n  x: 1\n"),
		ManifestChunks: chunks, ResultsClaim: "ort-runner-results", ResultsPrefix: "uid/round-2",
		Settings: WorkerSettings{Parallelism: 4, Deadline: 46 * time.Hour, RepositoryTimeout: 25 * time.Minute,
			CPURequest: "0.5", CPULimit: "1500m", MemoryRequest: "1.5Gi", MemoryLimit: "6Gi",
			EphemeralStorageRequest: "10G", EphemeralStorageLimit: "20000Mi"},
		Round: 2, RoundDeadline: 3*time.Hour + 17*time.Second,
	}
}

// canonical replaces quantities by the form the API server stores.
func canonical(settings WorkerSettings) WorkerSettings {
	forms := map[string]string{"2000m": "2", "0.5": "500m", "1.5Gi": "1536Mi"}
	for _, field := range []*string{&settings.CPURequest, &settings.CPULimit, &settings.MemoryRequest, &settings.MemoryLimit, &settings.EphemeralStorageRequest, &settings.EphemeralStorageLimit} {
		if form, ok := forms[*field]; ok {
			*field = form
		}
	}
	return settings
}

func TestRequestBodiesMatchClientGo(t *testing.T) {
	var mu sync.Mutex
	var bodies [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	}))
	defer server.Close()
	client, err := kube.New(kube.Config{Host: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	for name, resources := range map[string]WorkerResources{"a": testWorkerResources(t), "b": goldenVariant(t)} {
		t.Run(name, func(t *testing.T) {
			resources.Settings = canonical(resources.Settings)
			owner := testOwner()
			maps, err := BuildConfigMaps(owner, "oss", resources)
			if err != nil {
				t.Fatal(err)
			}
			job, err := BuildIndexedJob(owner, "oss", workerJobName(owner, resources.Round), resources)
			if err != nil {
				t.Fatal(err)
			}
			if got := job.Annotations[specHashAnnotation]; got != goldenHashes[name] {
				t.Errorf("spec hash=%s, client-go computed %s", got, goldenHashes[name])
			}
			mu.Lock()
			bodies = nil
			mu.Unlock()
			for _, configMap := range maps {
				if _, err := client.CreateConfigMap(context.Background(), configMap); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := client.CreateJob(context.Background(), job); err != nil {
				t.Fatal(err)
			}
			files := make([]string, 0, len(maps)+1)
			for index := range maps {
				files = append(files, fmt.Sprintf("golden-%s-configmap-%d.json", name, index))
			}
			files = append(files, "golden-"+name+"-job.json")
			if len(bodies) != len(files) {
				t.Fatalf("requests=%d want %d", len(bodies), len(files))
			}
			for index, file := range files {
				want, err := os.ReadFile(filepath.Join("testdata", file))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(bytes.TrimSpace(bodies[index]), bytes.TrimSpace(want)) {
					t.Errorf("%s differs from client-go:\n got: %s\nwant: %s", file, bodies[index], want)
				}
			}
		})
	}
}
