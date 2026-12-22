package orchestration

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/developer-overheid-nl/ort-runner/internal/kube"
)

// fakeClient is an in-memory kube.Interface. Like the API server, it sets the
// UID and creation time of created objects and copies objects in and out.
type fakeClient struct {
	mu         sync.Mutex
	pods       map[string]*kube.Pod
	configMaps map[string]*kube.ConfigMap
	jobs       map[string]*kube.Job
	actions    []fakeAction
	uids       int

	// Hooks run before the call; a non-nil error is returned instead.
	beforeCreateJob func(*kube.Job) error
	beforeGetJob    func() error
	beforeListPods  func() error
}

type fakeAction struct {
	verb, resource, name string
}

func newFakeClient(objects ...any) *fakeClient {
	client := &fakeClient{pods: map[string]*kube.Pod{}, configMaps: map[string]*kube.ConfigMap{}, jobs: map[string]*kube.Job{}}
	for _, object := range objects {
		switch object := object.(type) {
		case *kube.Pod:
			client.pods[key(object.Namespace, object.Name)] = clone(object)
		case *kube.ConfigMap:
			client.configMaps[key(object.Namespace, object.Name)] = clone(object)
		case *kube.Job:
			client.jobs[key(object.Namespace, object.Name)] = clone(object)
		default:
			panic(fmt.Sprintf("unsupported object %T", object))
		}
	}
	return client
}

func key(namespace, name string) string { return namespace + "/" + name }

func clone[T any](object *T) *T {
	data, err := json.Marshal(object)
	if err != nil {
		panic(err)
	}
	var copied T
	if err := json.Unmarshal(data, &copied); err != nil {
		panic(err)
	}
	return &copied
}

func notFound(resource, name string) error {
	return &kube.StatusError{Code: 404, Reason: kube.ReasonNotFound, Message: fmt.Sprintf("%s %q not found", resource, name)}
}

func (c *fakeClient) record(verb, resource, name string) {
	c.actions = append(c.actions, fakeAction{verb, resource, name})
}

func (c *fakeClient) Actions() []fakeAction {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.actions)
}

func (c *fakeClient) setCreated(meta *kube.ObjectMeta) {
	c.uids++
	meta.UID = kube.UID(fmt.Sprintf("uid-%d", c.uids))
	meta.CreationTimestamp = time.Now().UTC().Truncate(time.Second)
}

func (c *fakeClient) GetPod(_ context.Context, namespace, name string) (*kube.Pod, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("get", "pods", name)
	pod, ok := c.pods[key(namespace, name)]
	if !ok {
		return nil, notFound("pods", name)
	}
	return clone(pod), nil
}

func (c *fakeClient) ListPods(_ context.Context, namespace, labelSelector string) (*kube.PodList, error) {
	if c.beforeListPods != nil {
		if err := c.beforeListPods(); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("list", "pods", labelSelector)
	label, value, _ := strings.Cut(labelSelector, "=")
	list := &kube.PodList{Items: []kube.Pod{}}
	for _, name := range slices.Sorted(maps.Keys(c.pods)) {
		pod := c.pods[name]
		if pod.Namespace == namespace && (labelSelector == "" || pod.Labels[label] == value) {
			list.Items = append(list.Items, *clone(pod))
		}
	}
	return list, nil
}

func (c *fakeClient) DeletePod(_ context.Context, namespace, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("delete", "pods", name)
	if _, ok := c.pods[key(namespace, name)]; !ok {
		return notFound("pods", name)
	}
	delete(c.pods, key(namespace, name))
	return nil
}

func (c *fakeClient) GetJob(_ context.Context, namespace, name string) (*kube.Job, error) {
	if c.beforeGetJob != nil {
		if err := c.beforeGetJob(); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("get", "jobs", name)
	job, ok := c.jobs[key(namespace, name)]
	if !ok {
		return nil, notFound("jobs.batch", name)
	}
	return clone(job), nil
}

func (c *fakeClient) CreateJob(_ context.Context, job *kube.Job) (*kube.Job, error) {
	if c.beforeCreateJob != nil {
		if err := c.beforeCreateJob(job); err != nil {
			return nil, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("create", "jobs", job.Name)
	if _, ok := c.jobs[key(job.Namespace, job.Name)]; ok {
		return nil, &kube.StatusError{Code: 409, Reason: kube.ReasonAlreadyExists}
	}
	created := clone(job)
	c.setCreated(&created.ObjectMeta)
	c.jobs[key(job.Namespace, job.Name)] = created
	return clone(created), nil
}

func (c *fakeClient) GetConfigMap(_ context.Context, namespace, name string) (*kube.ConfigMap, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("get", "configmaps", name)
	configMap, ok := c.configMaps[key(namespace, name)]
	if !ok {
		return nil, notFound("configmaps", name)
	}
	return clone(configMap), nil
}

func (c *fakeClient) CreateConfigMap(_ context.Context, configMap *kube.ConfigMap) (*kube.ConfigMap, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.record("create", "configmaps", configMap.Name)
	if _, ok := c.configMaps[key(configMap.Namespace, configMap.Name)]; ok {
		return nil, &kube.StatusError{Code: 409, Reason: kube.ReasonAlreadyExists}
	}
	created := clone(configMap)
	c.setCreated(&created.ObjectMeta)
	c.configMaps[key(configMap.Namespace, configMap.Name)] = created
	return clone(created), nil
}

// The methods below are for tests only; they are not recorded as actions.

func (c *fakeClient) listJobs() []kube.Job {
	c.mu.Lock()
	defer c.mu.Unlock()
	var jobs []kube.Job
	for _, name := range slices.Sorted(maps.Keys(c.jobs)) {
		jobs = append(jobs, *clone(c.jobs[name]))
	}
	return jobs
}

func (c *fakeClient) listConfigMaps() []kube.ConfigMap {
	c.mu.Lock()
	defer c.mu.Unlock()
	var configMaps []kube.ConfigMap
	for _, name := range slices.Sorted(maps.Keys(c.configMaps)) {
		configMaps = append(configMaps, *clone(c.configMaps[name]))
	}
	return configMaps
}

func (c *fakeClient) podNames() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var names []string
	for _, pod := range c.pods {
		names = append(names, pod.Name)
	}
	slices.Sort(names)
	return names
}

func (c *fakeClient) putJob(job *kube.Job) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.jobs[key(job.Namespace, job.Name)] = clone(job)
}

func (c *fakeClient) putPod(pod *kube.Pod) {
	c.mu.Lock()
	defer c.mu.Unlock()
	created := clone(pod)
	c.setCreated(&created.ObjectMeta)
	c.pods[key(pod.Namespace, pod.Name)] = created
}

func (c *fakeClient) deleteJob(namespace, name string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.jobs, key(namespace, name))
}
