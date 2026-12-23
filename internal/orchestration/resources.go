package orchestration

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/developer-overheid-nl/ort-runner/internal/kube"
)

const (
	resourcePurposeLabel = "ort-runner.developer.overheid.nl/resource-purpose"
	resourceDigestLabel  = "ort-runner.developer.overheid.nl/digest"
	chunkCountAnnotation = "ort-runner.developer.overheid.nl/chunk-count"
	rulesFile            = "evaluator.rules.kts"
	rulesManifestFile    = "rules.yml"
	ortConfigFile        = "config.yml"
	specHashAnnotation   = "ort-runner.developer.overheid.nl/spec-hash"
	manifestChunkKey     = "chunk.json"
	rulesVolumeName      = "rules"
	manifestVolumeName   = "manifest"
	gradleVolumeName     = "gradle"
	outputVolumeName     = "output"
	tmpVolumeName        = "tmp"
	varTmpVolumeName     = "var-tmp"
	homeVolumeName       = "home"
	cargoVolumeName      = "cargo"
	scanContainerName    = "scan"
	// Kubernetes sets this variable in every container of an Indexed Job Pod.
	completionIndexVariable = "JOB_COMPLETION_INDEX"

	// The tenant admission policy allows a Job backoffLimit of at most 10. It
	// counts failed Pods across all indexes; when a round reaches it, the
	// controller continues the unfinished repositories in a new round.
	jobBackoffLimit = 10
	// A Pod only fails on OOM, eviction or node loss; a repository is not retried
	// within a round so that such failures use as little of the budget as possible.
	retriesPerRepository = 0
	// ORT gets half of the container memory; Gradle, package managers and JVM
	// native memory share the rest. It follows ORT_WORKER_MEMORY_LIMIT.
	ortJavaOptions   = "-XX:MaxRAMPercentage=50"
	gradleProperties = "org.gradle.jvmargs=-Xmx2g -XX:MaxMetaspaceSize=512m\norg.gradle.daemon=false\n"
	// uid and gid of the "ort" user in the ORT image. runAsNonRoot can only be
	// verified with a numeric user, and the image declares the user by name.
	ortUser = 1000
)

// WorkerResources describes one batch of repository workers.
type WorkerResources struct {
	Image           string
	BatchID         string
	RepositoryCount int
	Rules           []byte // evaluator.rules.kts
	RulesManifest   []byte // rules.yml; optional
	ORTConfig       []byte // config.yml; optional
	ManifestChunks  []Chunk
	// ResultsClaim is the shared volume the workers write their results to;
	// ResultsPrefix is the directory of this round on it. Each worker sees only
	// <ResultsPrefix>/<completion index>.
	ResultsClaim  string
	ResultsPrefix string
	Settings      WorkerSettings
	// Round numbers the worker Jobs of one batch; RoundDeadline is the time left
	// in the batch when the round starts.
	Round         int
	RoundDeadline time.Duration
}

// WorkerSettings are the operator-tunable limits of a batch.
type WorkerSettings struct {
	Parallelism             int32
	Deadline                time.Duration
	RepositoryTimeout       time.Duration
	CPURequest              string
	CPULimit                string
	MemoryRequest           string
	MemoryLimit             string
	EphemeralStorageRequest string
	EphemeralStorageLimit   string
}

type workerQuantities struct {
	requests, limits kube.ResourceList
}

func (settings WorkerSettings) Validate() error {
	_, err := settings.quantities()
	return err
}

func (settings WorkerSettings) quantities() (workerQuantities, error) {
	if settings.Parallelism < 1 || settings.Parallelism > 100 {
		return workerQuantities{}, fmt.Errorf("parallelism must be between 1 and 100")
	}
	if settings.Deadline <= 0 || settings.RepositoryTimeout <= 0 {
		return workerQuantities{}, fmt.Errorf("batch deadline and repository timeout must be positive")
	}
	parse := func(name, value string) (kube.Quantity, error) {
		quantity, err := kube.ParseQuantity(value)
		if err != nil || quantity.Sign() <= 0 {
			return "", fmt.Errorf("invalid worker %s %q", name, value)
		}
		return quantity, nil
	}
	result := workerQuantities{requests: kube.ResourceList{}, limits: kube.ResourceList{}}
	for _, field := range []struct {
		list  kube.ResourceList
		name  kube.ResourceName
		label string
		value string
	}{
		{result.requests, kube.ResourceCPU, "CPU request", settings.CPURequest},
		{result.limits, kube.ResourceCPU, "CPU limit", settings.CPULimit},
		{result.requests, kube.ResourceMemory, "memory request", settings.MemoryRequest},
		{result.limits, kube.ResourceMemory, "memory limit", settings.MemoryLimit},
		{result.requests, kube.ResourceEphemeralStorage, "ephemeral storage request", settings.EphemeralStorageRequest},
		{result.limits, kube.ResourceEphemeralStorage, "ephemeral storage limit", settings.EphemeralStorageLimit},
	} {
		quantity, err := parse(field.label, field.value)
		if err != nil {
			return workerQuantities{}, err
		}
		field.list[field.name] = quantity
	}
	return result, nil
}

func BuildConfigMaps(owner kube.OwnerReference, namespace string, resources WorkerResources) ([]*kube.ConfigMap, error) {
	if err := validateResources(owner, namespace, resources); err != nil {
		return nil, err
	}
	immutable := true
	rulesData := map[string]string{rulesFile: string(resources.Rules), "gradle.properties": gradleProperties}
	if len(resources.RulesManifest) > 0 {
		rulesData[rulesManifestFile] = string(resources.RulesManifest)
	}
	if len(resources.ORTConfig) > 0 {
		rulesData[ortConfigFile] = string(resources.ORTConfig)
	}
	maps := []*kube.ConfigMap{{
		ObjectMeta: kube.ObjectMeta{
			Name:            rulesConfigMapName(owner),
			Namespace:       namespace,
			OwnerReferences: []kube.OwnerReference{owner},
			Labels:          resourceLabels("rules", digest(slices.Concat(resources.Rules, resources.RulesManifest, resources.ORTConfig))),
		},
		Immutable: &immutable,
		Data:      rulesData,
	}}
	for _, chunk := range resources.ManifestChunks {
		maps = append(maps, &kube.ConfigMap{
			ObjectMeta: kube.ObjectMeta{
				Name:            manifestConfigMapName(owner, resources.Round, chunk.Index),
				Namespace:       namespace,
				OwnerReferences: []kube.OwnerReference{owner},
				Labels:          resourceLabels("manifest", chunk.Digest),
				Annotations: map[string]string{
					chunkCountAnnotation: fmt.Sprint(chunk.Count),
				},
			},
			Immutable: &immutable,
			Data:      map[string]string{manifestChunkKey: string(chunk.Data)},
		})
	}
	return maps, nil
}

// BuildIndexedJob creates one Pod per repository. The Pod runs the scan without
// any credentials and writes the result to its own directory on the shared
// results volume; the controller delivers it.
func BuildIndexedJob(owner kube.OwnerReference, namespace, name string, resources WorkerResources) (*kube.Job, error) {
	if name == "" {
		return nil, fmt.Errorf("job name is required")
	}
	if err := validateResources(owner, namespace, resources); err != nil {
		return nil, err
	}
	if resources.ResultsClaim == "" {
		return nil, fmt.Errorf("a results volume claim is required")
	}
	if err := validateResultsPrefix(resources.ResultsPrefix); err != nil {
		return nil, err
	}
	quantities, err := resources.Settings.quantities()
	if err != nil {
		return nil, err
	}

	rulesItems := []kube.KeyToPath{{Key: rulesFile, Path: rulesFile}}
	if len(resources.RulesManifest) > 0 {
		rulesItems = append(rulesItems, kube.KeyToPath{Key: rulesManifestFile, Path: rulesManifestFile})
	}
	if len(resources.ORTConfig) > 0 {
		rulesItems = append(rulesItems, kube.KeyToPath{Key: ortConfigFile, Path: ortConfigFile})
	}
	manifestSources := make([]kube.VolumeProjection, 0, len(resources.ManifestChunks))
	for _, chunk := range resources.ManifestChunks {
		manifestSources = append(manifestSources, configMapProjection(manifestConfigMapName(owner, resources.Round, chunk.Index),
			kube.KeyToPath{Key: manifestChunkKey, Path: fmt.Sprintf("chunk-%04d-%s.json", chunk.Index, chunk.Digest)}))
	}

	scan := kube.Container{
		Name:    scanContainerName,
		Image:   resources.Image,
		Command: []string{"ort-runner", "worker"},
		Env: []kube.EnvVar{
			{Name: "ORT_BATCH_ID", Value: resources.BatchID},
			{Name: "ORT_OUTPUT_DIR", Value: "/output"},
			{Name: "ORT_RESULTS_PREFIX", Value: resources.ResultsPrefix},
			{Name: "ORT_MANIFEST_DIR", Value: "/manifest"},
			{Name: "ORT_CONFIG_DIR", Value: "/config"},
			{Name: "ORT_OPTS", Value: ortJavaOptions},
			{Name: "ORT_REPOSITORY_TIMEOUT", Value: resources.Settings.RepositoryTimeout.String()},
		},
		Resources:       kube.ResourceRequirements{Requests: quantities.requests, Limits: quantities.limits},
		SecurityContext: restrictedContainer(),
		VolumeMounts: []kube.VolumeMount{
			{Name: rulesVolumeName, MountPath: "/config", ReadOnly: true},
			{Name: manifestVolumeName, MountPath: "/manifest", ReadOnly: true},
			{Name: gradleVolumeName, MountPath: "/home/ort/.gradle/gradle.properties", SubPath: "gradle.properties", ReadOnly: true},
			// Kubernetes sets JOB_COMPLETION_INDEX in every container of an Indexed
			// Job, so each worker only sees its own directory on the shared volume.
			{Name: outputVolumeName, MountPath: "/output", SubPathExpr: "$(ORT_RESULTS_PREFIX)/$(" + completionIndexVariable + ")"},
			// The root filesystem is read-only. ORT and the package managers write
			// here; the image sets GEM_HOME=/var/tmp/gem and CARGO_HOME=/opt/rust/cargo.
			{Name: tmpVolumeName, MountPath: "/tmp"},
			{Name: varTmpVolumeName, MountPath: "/var/tmp"},
			{Name: homeVolumeName, MountPath: "/home/ort"},
			{Name: cargoVolumeName, MountPath: "/opt/rust/cargo/registry", SubPath: "registry"},
			{Name: cargoVolumeName, MountPath: "/opt/rust/cargo/git", SubPath: "git"},
		},
	}

	labels := map[string]string{
		"app.kubernetes.io/name":                 "ort-runner",
		"app.kubernetes.io/component":            "worker",
		"ort-runner.developer.overheid.nl/batch": safeLabel(resources.BatchID),
	}
	completions := int32(resources.RepositoryCount)
	parallelism := resources.Settings.Parallelism
	completionMode := kube.IndexedCompletion
	retries := int32(retriesPerRepository)
	deadline := int64(resources.RoundDeadline / time.Second)
	job := &kube.Job{
		ObjectMeta: kube.ObjectMeta{Name: name, Namespace: namespace, OwnerReferences: []kube.OwnerReference{owner}, Labels: labels},
		Spec: kube.JobSpec{
			Completions:           &completions,
			Parallelism:           &parallelism,
			CompletionMode:        &completionMode,
			BackoffLimit:          ptrTo(int32(jobBackoffLimit)),
			BackoffLimitPerIndex:  &retries,
			ActiveDeadlineSeconds: &deadline,
			Template: kube.PodTemplateSpec{
				ObjectMeta: kube.ObjectMeta{Labels: labels},
				Spec: kube.PodSpec{
					AutomountServiceAccountToken: ptrTo(false),
					EnableServiceLinks:           ptrTo(false),
					RestartPolicy:                kube.RestartPolicyNever,
					SecurityContext: &kube.PodSecurityContext{
						RunAsNonRoot:   ptrTo(true),
						RunAsUser:      ptrTo(int64(ortUser)),
						RunAsGroup:     ptrTo(int64(ortUser)),
						FSGroup:        ptrTo(int64(ortUser)),
						SeccompProfile: &kube.SeccompProfile{Type: kube.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []kube.Container{scan},
					Volumes: []kube.Volume{
						projectedVolume(rulesVolumeName, configMapProjection(rulesConfigMapName(owner), rulesItems...)),
						projectedVolume(manifestVolumeName, manifestSources...),
						projectedVolume(gradleVolumeName, configMapProjection(rulesConfigMapName(owner), kube.KeyToPath{Key: "gradle.properties", Path: "gradle.properties"})),
						{Name: outputVolumeName, VolumeSource: kube.VolumeSource{PersistentVolumeClaim: &kube.PersistentVolumeClaimVolumeSource{ClaimName: resources.ResultsClaim}}},
						emptyDirVolume(tmpVolumeName),
						emptyDirVolume(varTmpVolumeName),
						emptyDirVolume(homeVolumeName),
						emptyDirVolume(cargoVolumeName),
					},
				},
			},
		},
	}
	job.Annotations = map[string]string{specHashAnnotation: jobSpecHash(job.Spec)}
	return job, nil
}

func validateResources(owner kube.OwnerReference, namespace string, resources WorkerResources) error {
	if namespace == "" {
		return fmt.Errorf("namespace is required")
	}
	if owner.UID == "" || owner.Name == "" {
		return fmt.Errorf("owner name and UID are required")
	}
	if resources.Image == "" || resources.BatchID == "" {
		return fmt.Errorf("worker image and batch ID are required")
	}
	if resources.RepositoryCount <= 0 || len(resources.ManifestChunks) == 0 {
		return fmt.Errorf("a batch needs at least one repository")
	}
	if resources.Round < 0 || resources.RoundDeadline < time.Second {
		return fmt.Errorf("round must not be negative and needs at least one second until the batch deadline")
	}
	if len(resources.Rules) == 0 {
		return fmt.Errorf("%s is required", rulesFile)
	}
	return resources.Settings.Validate()
}

// validateResultsPrefix accepts a relative path that stays inside the results
// volume; the kubelet refuses other subpaths, but only once the Pod starts.
func validateResultsPrefix(prefix string) error {
	if prefix == "" || filepath.IsAbs(prefix) || filepath.Clean(prefix) != prefix || !filepath.IsLocal(prefix) {
		return fmt.Errorf("results prefix %q must be a clean relative path inside the results volume", prefix)
	}
	return nil
}

func restrictedContainer() *kube.SecurityContext {
	return &kube.SecurityContext{
		AllowPrivilegeEscalation: ptrTo(false),
		Capabilities:             &kube.Capabilities{Drop: []kube.Capability{"ALL"}},
		ReadOnlyRootFilesystem:   ptrTo(true),
	}
}

// emptyDir volumes count towards the ephemeral-storage limit of the Pod, just
// like the writable container layer did.
func emptyDirVolume(name string) kube.Volume {
	return kube.Volume{Name: name, VolumeSource: kube.VolumeSource{EmptyDir: &kube.EmptyDirVolumeSource{}}}
}

func configMapProjection(name string, items ...kube.KeyToPath) kube.VolumeProjection {
	return kube.VolumeProjection{ConfigMap: &kube.ConfigMapProjection{LocalObjectReference: kube.LocalObjectReference{Name: name}, Items: items}}
}

func projectedVolume(name string, sources ...kube.VolumeProjection) kube.Volume {
	return kube.Volume{Name: name, VolumeSource: kube.VolumeSource{Projected: &kube.ProjectedVolumeSource{Sources: sources}}}
}

const (
	dnsLabelLength = 63
	hashLength     = 10
	// Indexed Job Pods use "<job>-<index>" as hostname; an int32 index has at most 10 digits.
	workerJobNameLength = dnsLabelLength - len("-") - 10
)

func rulesConfigMapName(owner kube.OwnerReference) string {
	return resourceName(owner, "rules", dnsLabelLength)
}

func manifestConfigMapName(owner kube.OwnerReference, round, index int) string {
	return resourceName(owner, fmt.Sprintf("r%d-manifest-%04d", round, index), dnsLabelLength)
}

func workerJobName(owner kube.OwnerReference, round int) string {
	return resourceName(owner, fmt.Sprintf("r%d-workers", round), workerJobNameLength)
}

// resourceName derives a stable DNS-1123 name of at most maxLength characters
// from the controller Job, so a restarted controller finds its own resources.
func resourceName(owner kube.OwnerReference, purpose string, maxLength int) string {
	sum := sha256.Sum256([]byte(string(owner.UID) + "\x00" + purpose))
	prefix := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			return r
		}
		return '-'
	}, strings.ToLower(owner.Name+"-"+purpose))
	prefix = strings.Trim(prefix, "-")
	if limit := maxLength - len("-") - hashLength; len(prefix) > limit {
		prefix = strings.Trim(prefix[:limit], "-")
	}
	return prefix + "-" + hex.EncodeToString(sum[:])[:hashLength]
}

func resourceLabels(purpose, digest string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":      "ort-runner",
		"app.kubernetes.io/component": "batch-resource",
		resourcePurposeLabel:          purpose,
		resourceDigestLabel:           digest[:min(len(digest), 63)],
	}
}

func safeLabel(value string) string {
	value = strings.Trim(value, "-_.")
	if len(value) <= 63 {
		return value
	}
	sum := sha256.Sum256([]byte(value))
	return strings.Trim(value[:52], "-_.") + "-" + hex.EncodeToString(sum[:])[:10]
}

// jobSpecHash identifies the Job spec this package built, so a restarted
// controller can recognise its own Job without comparing fields the API
// server or an admission policy may default. The deadline is left out: a
// restart computes the time left in the batch anew.
func jobSpecHash(spec kube.JobSpec) string {
	spec.ActiveDeadlineSeconds = nil
	data, err := json.Marshal(spec)
	if err != nil {
		panic(fmt.Sprintf("marshal Job spec: %v", err))
	}
	return digest(data)
}

func ptrTo[T any](value T) *T { return &value }

func deref[T any](value *T, fallback T) T {
	if value == nil {
		return fallback
	}
	return *value
}
