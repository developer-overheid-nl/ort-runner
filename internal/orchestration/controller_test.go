package orchestration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/developer-overheid-nl/ort-runner/internal/kube"
	"github.com/developer-overheid-nl/ort-runner/internal/register"
)

func init() {
	// The fake client needs no 30-second pause between polls.
	jobPollInterval = time.Millisecond
}

func TestParseIndexes(t *testing.T) {
	got, err := ParseIndexes("0,2-4,7", 8)
	if err != nil || !slices.Equal(got, []int{0, 2, 3, 4, 7}) {
		t.Fatalf("indexes=%v err=%v", got, err)
	}
	empty, err := ParseIndexes("", 8)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty indexes=%v err=%v", empty, err)
	}
	for _, invalid := range []string{"-1", "3-2", "1,,2", "8", "1-999999999", "1,1"} {
		if _, err := ParseIndexes(invalid, 8); err == nil {
			t.Fatalf("accepted %q", invalid)
		}
	}
}

func TestRunControllerSkipsEmptyRepositorySet(t *testing.T) {
	server := repositoryServer(t, nil)
	defer server.Close()
	client := newFakeClient(controllerPod())
	cfg := controllerConfig(t, server.URL)

	summary, err := RunController(context.Background(), client, cfg)
	if err != nil || summary.Total != 0 || summary.Completed != 0 || summary.Failed != 0 {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
	for _, action := range client.Actions() {
		if action.verb == "create" {
			t.Fatalf("empty register created %s", action.resource)
		}
	}
}

func TestRunControllerCreatesAndAdoptsIndexedBatch(t *testing.T) {
	repositories := []register.Repository{{ID: "b", URL: "https://example.test/b.git"}, {ID: "a", URL: "https://example.test/a.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	finishJobs(t, client, jobResult{completed: "0-1"})
	cfg := controllerConfig(t, server.URL)

	first, err := RunController(context.Background(), client, cfg)
	if err != nil || first.Total != 2 || first.Completed != 2 || first.Failed != 0 {
		t.Fatalf("first summary=%+v err=%v", first, err)
	}
	created := countCreates(client.Actions())
	if created < 3 {
		t.Fatalf("expected config maps and job, creates=%d actions=%v", created, client.Actions())
	}
	jobs := client.listJobs()
	if len(jobs) != 1 {
		t.Fatalf("jobs=%d", len(jobs))
	}
	// The API server defaults fields, which must not count as a conflict.
	defaultMode := int32(0644)
	job := &jobs[0]
	for index := range job.Spec.Template.Spec.Volumes {
		if job.Spec.Template.Spec.Volumes[index].Projected != nil {
			job.Spec.Template.Spec.Volumes[index].Projected.DefaultMode = &defaultMode
		}
	}
	client.putJob(job)

	second, err := RunController(context.Background(), client, cfg)
	if err != nil || second.Total != first.Total || second.Completed != first.Completed || second.Failed != first.Failed || !slices.Equal(second.FailedRepositoryIDs, first.FailedRepositoryIDs) {
		t.Fatalf("adopted summary=%+v err=%v", second, err)
	}
	if got := countCreates(client.Actions()); got != created {
		t.Fatalf("adoption created extra resources: before=%d after=%d", created, got)
	}
}

func TestRunControllerRejectsConflictingResources(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	cfg := controllerConfig(t, server.URL)
	base := newFakeClient(controllerPod())
	finishJobs(t, base, jobResult{completed: "0"})
	if _, err := RunController(context.Background(), base, cfg); err != nil {
		t.Fatal(err)
	}
	maps := base.listConfigMaps()
	jobs := base.listJobs()

	for _, tc := range []struct {
		name   string
		mutate func([]*kube.ConfigMap, *kube.Job)
	}{
		{name: "digest", mutate: func(maps []*kube.ConfigMap, _ *kube.Job) { maps[0].Labels[resourceDigestLabel] = "wrong" }},
		{name: "owner", mutate: func(maps []*kube.ConfigMap, _ *kube.Job) { maps[0].OwnerReferences[0].UID = "other" }},
		{name: "job spec", mutate: func(_ []*kube.ConfigMap, job *kube.Job) { job.Annotations[specHashAnnotation] = "other" }},
		{name: "job owner", mutate: func(_ []*kube.ConfigMap, job *kube.Job) { job.OwnerReferences[0].UID = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := []any{controllerPod()}
			copiedMaps := make([]*kube.ConfigMap, len(maps))
			for i := range maps {
				copiedMaps[i] = clone(&maps[i])
				objects = append(objects, copiedMaps[i])
			}
			job := clone(&jobs[0])
			tc.mutate(copiedMaps, job)
			objects = append(objects, job)
			client := newFakeClient(objects...)
			if _, err := RunController(context.Background(), client, cfg); err == nil || !strings.Contains(err.Error(), "conflict") {
				t.Fatalf("conflict accepted: %v", err)
			}
			for _, action := range client.Actions() {
				if action.verb != "get" && action.verb != "list" {
					t.Fatalf("conflict mutated resource: %v", action)
				}
			}
		})
	}
}

func TestRunControllerReportsTerminalFailedIndex(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	finishJobs(t, client, jobResult{completed: "0", failed: "1", reason: kube.JobReasonFailedIndexes})
	reporter := &recordingFailureReporter{}
	cfg := controllerConfig(t, server.URL)
	cfg.ResultsURL = "https://example.test/results"
	cfg.FailureReporter = reporter

	summary, err := RunController(context.Background(), client, cfg)
	if err != nil || summary.Completed != 1 || summary.Failed != 1 || !slices.Equal(summary.FailedRepositoryIDs, []string{"b"}) {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
	if !slices.Equal(reporter.repositories, []string{"b"}) {
		t.Fatalf("reported=%v", reporter.repositories)
	}
}

func TestRunControllerDeliversCompletedIndexesFromTheirOwnDirectory(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"}, {ID: "c", URL: "https://example.test/c.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	finishJobs(t, client, jobResult{completed: "0,2", failed: "1", reason: kube.JobReasonFailedIndexes})
	deliverer := &recordingDeliverer{}
	cfg := controllerConfig(t, server.URL)
	cfg.ResultDeliverer = deliverer
	batchDir := filepath.Join(cfg.ResultsDir, "controller-uid")
	if err := os.MkdirAll(filepath.Join(batchDir, "round-0", "0"), 0700); err != nil {
		t.Fatal(err)
	}

	summary, err := RunController(context.Background(), client, cfg)
	if err != nil || summary.Completed != 2 || summary.Failed != 1 {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
	want := map[string]string{"a": filepath.Join(batchDir, "round-0", "0"), "c": filepath.Join(batchDir, "round-0", "2")}
	if len(deliverer.delivered) != len(want) || deliverer.delivered["a"] != want["a"] || deliverer.delivered["c"] != want["c"] {
		t.Fatalf("delivered=%v want=%v", deliverer.delivered, want)
	}
	if _, err := os.Stat(batchDir); !os.IsNotExist(err) {
		t.Fatalf("results of a finished batch are kept: %v", err)
	}
}

// A completed index whose result cannot be delivered, for example because the
// submission is for another repository, counts as failed and is reported.
func TestRunControllerReportsUndeliverableResultAsFailed(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	finishJobs(t, client, jobResult{completed: "0-1"})
	reporter := &recordingFailureReporter{}
	cfg := controllerConfig(t, server.URL)
	cfg.ResultDeliverer = &recordingDeliverer{fail: map[string]bool{"b": true}}
	cfg.ResultsURL = "https://example.test/results"
	cfg.FailureReporter = reporter

	summary, err := RunController(context.Background(), client, cfg)
	if err != nil || summary.Completed != 1 || summary.Failed != 1 || !slices.Equal(summary.FailedRepositoryIDs, []string{"b"}) {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
	if !slices.Equal(reporter.repositories, []string{"b"}) {
		t.Fatalf("reported=%v", reporter.repositories)
	}
}

func TestRunControllerUsesTheControllerResultsClaim(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	finishJobs(t, client, jobResult{completed: "0"})
	if _, err := RunController(context.Background(), client, controllerConfig(t, server.URL)); err != nil {
		t.Fatal(err)
	}
	jobs := client.listJobs()
	if len(jobs) != 1 {
		t.Fatalf("jobs=%d", len(jobs))
	}
	pod := jobs[0].Spec.Template.Spec
	claim := ""
	for _, volume := range pod.Volumes {
		if volume.PersistentVolumeClaim != nil {
			claim = volume.PersistentVolumeClaim.ClaimName
		}
	}
	if claim != "ort-results" || environment(pod.Containers[0])["ORT_RESULTS_PREFIX"].Value != "controller-uid/round-0" {
		t.Fatalf("claim=%q env=%+v", claim, pod.Containers[0].Env)
	}
}

func TestRunControllerRestartKeepsStoredManifestWhenRegisterChanges(t *testing.T) {
	requests := 0
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.Header().Set("Total-Pages", "1")
		fmt.Fprint(w, `[{"id":"a","url":"https://example.test/a.git"}]`)
	}))
	defer server.Close()
	client := newFakeClient(controllerPod())
	cfg := controllerConfig(t, server.URL)
	// A first attempt that stopped after storing its batch resources.
	manifest, err := NewManifest(cfg.BatchName, repositories)
	if err != nil {
		t.Fatal(err)
	}
	chunks, err := EncodeManifest(manifest, manifestChunkLimit)
	if err != nil {
		t.Fatal(err)
	}
	owner := controllerPod().OwnerReferences[0]
	maps, err := BuildConfigMaps(owner, "oss", WorkerResources{
		Image: "ghcr.io/example/ort-runner@sha256:1234", BatchID: cfg.BatchName, RepositoryCount: 1,
		Rules: []byte("licenseRule {}"), ManifestChunks: chunks, Settings: cfg.Settings,
		RoundDeadline: cfg.Settings.Deadline,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, configMap := range maps {
		if _, err := client.CreateConfigMap(context.Background(), configMap); err != nil {
			t.Fatal(err)
		}
	}
	// The register gained a repository in the meantime.
	server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.Header().Set("Total-Pages", "1")
		fmt.Fprint(w, `[{"id":"a","url":"https://example.test/a.git"},{"id":"b","url":"https://example.test/b.git"}]`)
	})
	finishJobs(t, client, jobResult{completed: "0"})

	summary, err := RunController(context.Background(), client, cfg)
	if err != nil || summary.Total != 1 || summary.Completed != 1 || requests != 0 {
		t.Fatalf("summary=%+v requests=%d err=%v", summary, requests, err)
	}
}

func TestRunControllerCountsUnfinishedIndexesAsFailed(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	// Deadline exceeded: index 1 never ran, so it is neither completed nor failed.
	finishJobs(t, client, jobResult{completed: "0", reason: kube.JobReasonDeadlineExceeded})

	summary, err := RunController(context.Background(), client, controllerConfig(t, server.URL))
	if err != nil || summary.Completed != 1 || summary.Failed != 1 || !slices.Equal(summary.FailedRepositoryIDs, []string{"b"}) {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
}

func TestRunControllerContinuesUnfinishedRepositoriesInNewRound(t *testing.T) {
	repositories := []register.Repository{
		{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"},
		{ID: "c", URL: "https://example.test/c.git"}, {ID: "d", URL: "https://example.test/d.git"},
	}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	// Round 0 hits the backoff limit: a completed, b failed, c and d unfinished.
	// Round 1 runs only c and d (indexes 0 and 1 of its own manifest).
	finishJobs(t, client,
		jobResult{completed: "0", failed: "1", reason: kube.JobReasonBackoffLimitExceeded},
		jobResult{completed: "0-1"},
	)

	summary, err := RunController(context.Background(), client, controllerConfig(t, server.URL))
	if err != nil || summary.Total != 4 || summary.Completed != 3 || summary.Failed != 1 || summary.Rounds != 2 || !slices.Equal(summary.FailedRepositoryIDs, []string{"b"}) {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
	for _, job := range client.listJobs() {
		if *job.Spec.BackoffLimit != 10 || *job.Spec.BackoffLimitPerIndex != 0 {
			t.Fatalf("job %s exceeds the tenant backoff policy: %d/%d", job.Name, *job.Spec.BackoffLimit, *job.Spec.BackoffLimitPerIndex)
		}
		if strings.Contains(job.Name, "r1-workers") && *job.Spec.Completions != 2 {
			t.Fatalf("round 1 runs %d repositories, want 2", *job.Spec.Completions)
		}
	}
}

func TestRunControllerStopsWhenRoundMakesNoProgress(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	finishJobs(t, client, jobResult{reason: kube.JobReasonBackoffLimitExceeded})

	summary, err := RunController(context.Background(), client, controllerConfig(t, server.URL))
	if err != nil || summary.Rounds != 1 || summary.Failed != 2 {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
}

func TestRunControllerResumesLaterRoundAfterRestart(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	cfg := controllerConfig(t, server.URL)
	// First attempt: round 0 hits the limit, then the controller is stopped
	// while round 1 is running. The reactor is registered before finishJobs
	// starts using the client.
	ctx, cancel := context.WithCancel(context.Background())
	client.beforeCreateJob = func(job *kube.Job) error {
		if strings.Contains(job.Name, "r1-workers") {
			cancel()
		}
		return nil
	}
	finishJobs(t, client, jobResult{completed: "0", reason: kube.JobReasonBackoffLimitExceeded})
	if _, err := RunController(ctx, client, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("first attempt: %v", err)
	}
	created := countCreates(client.Actions())

	// The restarted controller adopts both rounds and only waits for round 1.
	finishJobs(t, client, jobResult{completed: "0", reason: kube.JobReasonBackoffLimitExceeded}, jobResult{completed: "0"})
	summary, err := RunController(context.Background(), client, cfg)
	if err != nil || summary.Completed != 2 || summary.Failed != 0 || summary.Rounds != 2 {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
	if countCreates(client.Actions()) != created {
		t.Fatal("restart created new batch resources")
	}
}

func TestRunControllerNeverRecreatesAFinishedRound(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	cfg := controllerConfig(t, server.URL)
	ctx, cancel := context.WithCancel(context.Background())
	client.beforeCreateJob = func(job *kube.Job) error {
		if strings.Contains(job.Name, "r1-workers") {
			cancel()
		}
		return nil
	}
	finishJobs(t, client, jobResult{completed: "0", reason: kube.JobReasonBackoffLimitExceeded})
	if _, err := RunController(ctx, client, cfg); !errors.Is(err, context.Canceled) {
		t.Fatalf("first attempt: %v", err)
	}
	// Round 0 is gone, for example removed by hand, while round 1 exists.
	client.deleteJob("oss", workerJobName(controllerPod().OwnerReferences[0], 0))
	created := countCreates(client.Actions())

	if _, err := RunController(context.Background(), client, cfg); err == nil || !strings.Contains(err.Error(), "round 0") {
		t.Fatalf("restart did not refuse to rerun round 0: %v", err)
	}
	if countCreates(client.Actions()) != created {
		t.Fatal("restart recreated batch resources")
	}
}

func TestRunControllerRemovesPodsOfFinishedRound(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}, {ID: "b", URL: "https://example.test/b.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	other := &kube.Pod{ObjectMeta: kube.ObjectMeta{Name: "other", Namespace: "oss"}}
	client := newFakeClient(controllerPod(), other)
	evicted := kube.Pod{
		ObjectMeta: kube.ObjectMeta{Name: "worker-1", Annotations: map[string]string{kube.JobCompletionIndexAnnotation: "1"}},
		Status:     kube.PodStatus{Phase: kube.PodFailed, Reason: "Evicted", Message: "The node was low on resource: ephemeral-storage."},
	}
	finishJobs(t, client, jobResult{completed: "0", failed: "1", reason: kube.JobReasonFailedIndexes, pods: []kube.Pod{
		{ObjectMeta: kube.ObjectMeta{Name: "worker-0"}, Status: kube.PodStatus{Phase: kube.PodSucceeded}},
		evicted,
	}})

	if _, err := RunController(context.Background(), client, controllerConfig(t, server.URL)); err != nil {
		t.Fatal(err)
	}
	if names := client.podNames(); !slices.Equal(names, []string{"controller-pod", "other"}) {
		t.Fatalf("remaining pods=%v", names)
	}
}

func TestRunControllerToleratesFailingPodCleanup(t *testing.T) {
	repositories := []register.Repository{{ID: "a", URL: "https://example.test/a.git"}}
	server := repositoryServer(t, repositories)
	defer server.Close()
	client := newFakeClient(controllerPod())
	client.beforeListPods = func() error {
		return &kube.StatusError{Code: 403, Reason: "Forbidden", Message: "no list permission"}
	}
	finishJobs(t, client, jobResult{completed: "0"})

	summary, err := RunController(context.Background(), client, controllerConfig(t, server.URL))
	if err != nil || summary.Completed != 1 {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
}

func TestPodFailureReason(t *testing.T) {
	oom := kube.Pod{Status: kube.PodStatus{InitContainerStatuses: []kube.ContainerStatus{{
		Name: "scan", State: kube.ContainerState{Terminated: &kube.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}},
	}}}}
	for _, tc := range []struct {
		pod  kube.Pod
		want string
	}{
		{kube.Pod{Status: kube.PodStatus{Reason: "Evicted"}}, "Evicted"},
		{oom, "scan: OOMKilled"},
		{kube.Pod{}, "unknown"},
	} {
		if got := podFailureReason(tc.pod); got != tc.want {
			t.Fatalf("reason=%q want %q", got, tc.want)
		}
	}
}

func TestRunControllerSurvivesTransientAPIErrors(t *testing.T) {
	server := repositoryServer(t, []register.Repository{{ID: "a", URL: "https://example.test/a.git"}})
	defer server.Close()
	client := newFakeClient(controllerPod())
	var failures atomic.Int32
	client.beforeGetJob = func() error {
		// Fail a few reads once the worker Job exists, as an API server restart would.
		if len(client.listJobs()) > 0 && failures.Add(1) <= 3 {
			return &kube.StatusError{Code: 503, Reason: "ServiceUnavailable", Message: "API server restarting"}
		}
		return nil
	}
	finishJobs(t, client, jobResult{completed: "0"})

	summary, err := RunController(context.Background(), client, controllerConfig(t, server.URL))
	if err != nil || summary.Completed != 1 {
		t.Fatalf("summary=%+v err=%v", summary, err)
	}
}

func TestRunControllerCancellationStopsObservation(t *testing.T) {
	server := repositoryServer(t, []register.Repository{{ID: "a", URL: "https://example.test/a.git"}})
	defer server.Close()
	client := newFakeClient(controllerPod())
	ctx, cancel := context.WithCancel(context.Background())
	client.beforeCreateJob = func(*kube.Job) error {
		cancel()
		return nil
	}
	_, err := RunController(ctx, client, controllerConfig(t, server.URL))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation not returned: %v", err)
	}
}

func TestRunControllerRejectsInvalidControllerPod(t *testing.T) {
	server := repositoryServer(t, nil)
	defer server.Close()
	for _, tc := range []struct {
		name   string
		mutate func(*kube.Pod)
	}{
		{name: "no job owner", mutate: func(pod *kube.Pod) { pod.OwnerReferences = nil }},
		{name: "runner container missing", mutate: func(pod *kube.Pod) { pod.Spec.Containers[0].Name = "other" }},
		{name: "results not mounted", mutate: func(pod *kube.Pod) { pod.Spec.Containers[0].VolumeMounts = nil }},
		{name: "results not a claim", mutate: func(pod *kube.Pod) {
			pod.Spec.Volumes[0].VolumeSource = kube.VolumeSource{EmptyDir: &kube.EmptyDirVolumeSource{}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := controllerPod()
			tc.mutate(pod)
			if _, err := RunController(context.Background(), newFakeClient(pod), controllerConfig(t, server.URL)); err == nil {
				t.Fatal("invalid controller pod accepted")
			}
		})
	}
}

// recordingDeliverer records which repository the controller delivered from
// which result directory, and fails for the repositories in fail.
type recordingDeliverer struct {
	mu        sync.Mutex
	delivered map[string]string
	fail      map[string]bool
}

func (d *recordingDeliverer) DeliverResult(_ context.Context, _ string, repository register.Repository, dir string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.delivered == nil {
		d.delivered = map[string]string{}
	}
	d.delivered[repository.ID] = dir
	if d.fail[repository.ID] {
		return errors.New("delivery failed")
	}
	return nil
}

type recordingFailureReporter struct {
	mu           sync.Mutex
	repositories []string
}

func (r *recordingFailureReporter) ReportFailedIndex(_ context.Context, _ string, repository register.Repository) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.repositories = append(r.repositories, repository.ID)
	return nil
}

func controllerPod() *kube.Pod {
	controller := true
	return &kube.Pod{
		ObjectMeta: kube.ObjectMeta{Name: "controller-pod", Namespace: "oss", OwnerReferences: []kube.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "controller-job", UID: "controller-uid", Controller: &controller}}},
		Spec: kube.PodSpec{Volumes: []kube.Volume{{
			Name: "results", VolumeSource: kube.VolumeSource{PersistentVolumeClaim: &kube.PersistentVolumeClaimVolumeSource{ClaimName: "ort-results"}},
		}}, Containers: []kube.Container{{
			Name: "ort-runner", Image: "ghcr.io/example/ort-runner@sha256:1234",
			VolumeMounts: []kube.VolumeMount{{Name: "results", MountPath: "/results"}},
			Env: []kube.EnvVar{
				{Name: "ORT_RESULTS_URL", Value: "https://example.test/results"},
				{Name: "AUTH_CLIENT_ID", Value: "runner"},
				{Name: "AUTH_CLIENT_SECRET", ValueFrom: &kube.EnvVarSource{SecretKeyRef: &kube.SecretKeySelector{LocalObjectReference: kube.LocalObjectReference{Name: "auth"}, Key: "secret"}}},
				{Name: "ORT_REGISTER_API_KEY", ValueFrom: &kube.EnvVarSource{SecretKeyRef: &kube.SecretKeySelector{LocalObjectReference: kube.LocalObjectReference{Name: "register"}, Key: "key"}}},
			},
		}}},
	}
}

func controllerConfig(t *testing.T, repositoriesURL string) ControllerConfig {
	t.Helper()
	configDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(configDir, "evaluator.rules.kts"), []byte("licenseRule {}"), 0600); err != nil {
		t.Fatal(err)
	}
	return ControllerConfig{
		Namespace: "oss", PodName: "controller-pod", ContainerName: "ort-runner", BatchName: "batch-1",
		RepositoriesURL: repositoriesURL, ConfigDir: configDir, Settings: testSettings(),
		RegisterClient: register.Client{HTTP: http.DefaultClient},
		// The controller Pod mounts the results claim at /results; tests use a temporary directory instead.
		ResultsMountPath: "/results", ResultsDir: t.TempDir(), ResultDeliverer: &recordingDeliverer{},
	}
}

func repositoryServer(t *testing.T, repositories []register.Repository) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Total-Pages", "1")
		if repositories == nil {
			w.Header().Set("Total-Pages", "0")
			fmt.Fprint(w, `[]`)
			return
		}
		fmt.Fprint(w, `[`)
		for index, repository := range repositories {
			if index > 0 {
				fmt.Fprint(w, `,`)
			}
			fmt.Fprintf(w, `{"id":%q,"url":%q}`, repository.ID, repository.URL)
		}
		fmt.Fprint(w, `]`)
	}))
}

type jobResult struct {
	completed, failed string
	reason            string // empty: the Job completed
	// pods are created as Pods of the worker Job before it finishes.
	pods []kube.Pod
}

// finishJobs gives each new worker Job, in creation order, the next result.
func finishJobs(t *testing.T, client *fakeClient, results ...jobResult) {
	t.Helper()
	go func() {
		finished := map[string]bool{}
		deadline := time.Now().Add(10 * time.Second)
		for len(finished) < len(results) && time.Now().Before(deadline) {
			for _, item := range client.listJobs() {
				if finished[item.Name] {
					continue
				}
				result := results[len(finished)]
				for _, pod := range result.pods {
					pod.Namespace = item.Namespace
					pod.Labels = map[string]string{kube.JobNameLabel: item.Name}
					pod.OwnerReferences = []kube.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: item.Name, UID: item.UID, Controller: ptrTo(true)}}
					client.putPod(&pod)
				}
				job := clone(&item)
				job.Status.CompletedIndexes = result.completed
				if result.failed != "" {
					job.Status.FailedIndexes = &result.failed
				}
				condition := kube.JobCondition{Type: kube.JobComplete, Status: kube.ConditionTrue}
				if result.reason != "" {
					condition = kube.JobCondition{Type: kube.JobFailed, Status: kube.ConditionTrue, Reason: result.reason}
				}
				job.Status.Conditions = append(job.Status.Conditions, condition)
				client.putJob(job)
				finished[item.Name] = true
			}
			time.Sleep(time.Millisecond)
		}
		if len(finished) < len(results) {
			t.Errorf("only %d of %d worker Jobs were created", len(finished), len(results))
		}
	}()
}

func countCreates(actions []fakeAction) int {
	count := 0
	for _, action := range actions {
		if action.verb == "create" {
			count++
		}
	}
	return count
}
