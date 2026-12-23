package main

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/developer-overheid-nl/ort-runner/internal/kube"
)

func TestControllerCommandRejectsKubernetesBefore133(t *testing.T) {
	setValidControllerEnv(t)
	original := controllerDependencies
	controllerDependencies = func(context.Context) (kube.Interface, *kube.VersionInfo, error) {
		// The version check comes before any API call, so no client is needed.
		return nil, &kube.VersionInfo{Major: "1", Minor: "32", GitVersion: "v1.32.9"}, nil
	}
	defer func() { controllerDependencies = original }()
	var output bytes.Buffer
	if code := execute(context.Background(), []string{"controller"}, &output, &output); code != 2 || !bytes.Contains(output.Bytes(), []byte("1.33")) {
		t.Fatalf("exit=%d output=%s", code, output.String())
	}
}

func TestControllerVersionValidation(t *testing.T) {
	for _, tc := range []struct {
		version *kube.VersionInfo
		valid   bool
	}{
		{version: &kube.VersionInfo{Major: "1", Minor: "33+", GitVersion: "v1.33.0"}, valid: true},
		{version: &kube.VersionInfo{Major: "1", Minor: "35", GitVersion: "v1.35.1"}, valid: true},
		{version: &kube.VersionInfo{Major: "1", Minor: "32", GitVersion: "v1.32.9"}, valid: false},
		{version: &kube.VersionInfo{Major: "2", Minor: "0", GitVersion: "v2.0.0"}, valid: false},
	} {
		if err := requireSupportedKubernetes(tc.version); (err == nil) != tc.valid {
			t.Fatalf("version=%+v valid=%t err=%v", tc.version, tc.valid, err)
		}
	}
}

func TestControllerCommandRejectsInvalidSettingsAndArguments(t *testing.T) {
	for _, tc := range []struct {
		name, variable, value string
		args                  []string
	}{
		{name: "parallelism", variable: "ORT_PARALLELISM", value: "101"},
		{name: "deadline", variable: "ORT_BATCH_DEADLINE", value: "-1h"},
		{name: "storage", variable: "ORT_WORKER_EPHEMERAL_STORAGE_LIMIT", value: "lots"},
		{name: "arguments", args: []string{"--help"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setValidControllerEnv(t)
			if tc.variable != "" {
				t.Setenv(tc.variable, tc.value)
			}
			var output bytes.Buffer
			if code := execute(context.Background(), append([]string{"controller"}, tc.args...), &output, &output); code != 2 {
				t.Fatalf("exit=%d output=%s", code, output.String())
			}
		})
	}
}

func setValidControllerEnv(t *testing.T) {
	t.Helper()
	clearControllerEnv(t)
	for _, pair := range [][2]string{{"POD_NAMESPACE", "oss"}, {"POD_NAME", "controller"}, {"ORT_BATCH_ID", "batch-1"}, {"ORT_REPOSITORIES_URL", "http://127.0.0.1:1/repositories"}, {"ORT_CONFIG_DIR", "/config"}, {"ORT_RESULTS_DIR", "/results"}} {
		t.Setenv(pair[0], pair[1])
	}
}

func clearControllerEnv(t *testing.T) {
	t.Helper()
	for _, name := range []string{"POD_NAMESPACE", "POD_NAME", "ORT_BATCH_ID", "ORT_REPOSITORIES_URL", "ORT_RESULTS_URL", "ORT_RESULTS_DIR", "ORT_CONFIG_DIR", "ORT_PARALLELISM", "ORT_BATCH_DEADLINE", "ORT_WORKER_CPU_REQUEST", "ORT_WORKER_CPU_LIMIT", "ORT_WORKER_MEMORY_REQUEST", "ORT_WORKER_MEMORY_LIMIT", "ORT_WORKER_EPHEMERAL_STORAGE_REQUEST", "ORT_WORKER_EPHEMERAL_STORAGE_LIMIT", "ORT_REGISTER_API_KEY"} {
		t.Setenv(name, "")
	}
	clearAuthEnv(t)
}

func TestControllerConfigReadsResultsDirectory(t *testing.T) {
	setValidControllerEnv(t)
	cfg, err := loadControllerConfig()
	if err != nil {
		t.Fatal(err)
	}
	if run := cfg.Orchestration; run.ResultsMountPath != "/results" || run.ResultsDir != "/results" {
		t.Fatalf("results mount=%q dir=%q", run.ResultsMountPath, run.ResultsDir)
	}
}

func TestControllerConfigReportsAllProblemsAtOnce(t *testing.T) {
	clearControllerEnv(t)
	t.Setenv("ORT_PARALLELISM", "ten")
	_, err := loadControllerConfig()
	for _, want := range []string{"POD_NAMESPACE", "POD_NAME", "ORT_BATCH_ID", "ORT_REPOSITORIES_URL", "ORT_CONFIG_DIR", "ORT_RESULTS_DIR", "ORT_PARALLELISM"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("error does not mention %s: %v", want, err)
		}
	}
}
