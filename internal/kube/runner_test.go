package kube

import (
	"context"
	"errors"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestListDeploymentsReturnsStablePageAndOptions(t *testing.T) {
	replicas := int32(3)
	client := fake.NewSimpleClientset(&appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name: "api", Namespace: "test", UID: types.UID("deploy-1"),
			Generation: 4, ResourceVersion: "18", Labels: map[string]string{"app": "api"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{
					{Name: "sidecar", Image: "example/sidecar:v1"},
					{Name: "api", Image: "example/api:v2"},
				}},
			},
		},
		Status: appsv1.DeploymentStatus{ReadyReplicas: 2, UpdatedReplicas: 3, AvailableReplicas: 2},
	})
	runner := NewWithApps(client.AppsV1(), "test")

	page, err := runner.ListDeployments(context.Background(), ListDeploymentsInput{
		Namespace: "test", LabelSelector: "app=api", Limit: 20, Continue: " opaque+token ",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].UID != "deploy-1" || page.Items[0].DesiredReplicas != 3 {
		t.Fatalf("page=%#v", page)
	}
	if got := page.Items[0].Containers[0]; got.Name != "api" || got.Image != "example/api:v2" {
		t.Fatalf("first container=%#v", got)
	}
	action, ok := client.Actions()[0].(clienttesting.ListAction)
	if !ok {
		t.Fatalf("action=%T", client.Actions()[0])
	}
	options := action.GetListRestrictions()
	if options.Labels.String() != "app=api" {
		t.Fatalf("selector=%q", options.Labels.String())
	}
	// Continue and Limit are retained in the concrete action even though the
	// compatibility ListAction interface exposes only label/field restrictions.
	concrete, ok := client.Actions()[0].(clienttesting.ListActionImpl)
	if !ok || concrete.ListOptions.Limit != 20 || concrete.ListOptions.Continue != " opaque+token " {
		t.Fatalf("list options=%#v", client.Actions()[0])
	}
}

func TestUpdateDeploymentImageRejectsWhitespaceInImageBeforeCallingAPI(t *testing.T) {
	client := fake.NewSimpleClientset(testDeployment("example/api:v1"))
	runner := NewWithApps(client.AppsV1(), "test")
	_, err := runner.UpdateDeploymentImage(context.Background(), UpdateDeploymentImageInput{
		Namespace: "test", Name: "api", Container: "api", Image: " example/api:v2 ",
	})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("error=%v", err)
	}
	if len(client.Actions()) != 0 {
		t.Fatalf("unexpected actions=%#v", client.Actions())
	}
}

func TestListDeploymentsRejectsInvalidInputBeforeCallingAPI(t *testing.T) {
	client := fake.NewSimpleClientset()
	runner := NewWithApps(client.AppsV1(), "test")
	_, err := runner.ListDeployments(context.Background(), ListDeploymentsInput{Namespace: "Bad_Namespace"})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("error=%v", err)
	}
	if len(client.Actions()) != 0 {
		t.Fatalf("unexpected actions=%#v", client.Actions())
	}
}

func TestListDeploymentsClassifiesExpiredContinueToken(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.Fake.PrependReactor("list", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewResourceExpired("continue token is too old")
	})
	runner := NewWithApps(client.AppsV1(), "test")
	_, err := runner.ListDeployments(context.Background(), ListDeploymentsInput{
		Namespace: "test", Continue: "opaque-token",
	})
	if !errors.Is(err, ErrResourceExpired) {
		t.Fatalf("error=%v", err)
	}
}

func TestUpdateDeploymentImageRetriesConflictFromFreshGet(t *testing.T) {
	client := fake.NewSimpleClientset(testDeployment("example/api:v1"))
	updates := 0
	client.Fake.PrependReactor("update", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		updates++
		if updates == 1 {
			return true, nil, apierrors.NewConflict(
				schema.GroupResource{Group: "apps", Resource: "deployments"}, "api", errors.New("stale"),
			)
		}
		return false, nil, nil
	})
	runner := NewWithApps(client.AppsV1(), "test")

	result, err := runner.UpdateDeploymentImage(context.Background(), UpdateDeploymentImageInput{
		Namespace: "test", Name: "api", Container: "api", Image: "example/api:v2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Changed || result.PreviousImage != "example/api:v1" || updates != 2 {
		t.Fatalf("result=%#v updates=%d", result, updates)
	}
	gets := 0
	for _, action := range client.Actions() {
		if action.GetVerb() == "get" {
			gets++
		}
	}
	if gets != 2 {
		t.Fatalf("get actions=%d; want a fresh Get for each attempt", gets)
	}
}

func TestUpdateDeploymentImageIsIdempotent(t *testing.T) {
	client := fake.NewSimpleClientset(testDeployment("example/api:v2"))
	runner := NewWithApps(client.AppsV1(), "test")
	result, err := runner.UpdateDeploymentImage(context.Background(), UpdateDeploymentImageInput{
		Namespace: "test", Name: "api", Container: "api", Image: "example/api:v2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Changed {
		t.Fatalf("result=%#v", result)
	}
	for _, action := range client.Actions() {
		if action.GetVerb() == "update" {
			t.Fatalf("unexpected update action=%#v", action)
		}
	}
}

func TestUpdateDeploymentImageDoesNotRetryMissingContainer(t *testing.T) {
	client := fake.NewSimpleClientset(testDeployment("example/api:v1"))
	runner := NewWithApps(client.AppsV1(), "test")
	_, err := runner.UpdateDeploymentImage(context.Background(), UpdateDeploymentImageInput{
		Namespace: "test", Name: "api", Container: "missing", Image: "example/api:v2",
	})
	if !errors.Is(err, ErrContainerNotFound) {
		t.Fatalf("error=%v", err)
	}
	gets := 0
	for _, action := range client.Actions() {
		if action.GetVerb() == "get" {
			gets++
		}
		if action.GetVerb() == "update" {
			t.Fatalf("unexpected update action=%#v", action)
		}
	}
	if gets != 1 {
		t.Fatalf("get actions=%d; missing container must not retry", gets)
	}
}

func TestUpdateDeploymentImagePreservesStatusErrorInChain(t *testing.T) {
	client := fake.NewSimpleClientset()
	runner := NewWithApps(client.AppsV1(), "test")
	_, err := runner.UpdateDeploymentImage(context.Background(), UpdateDeploymentImageInput{
		Namespace: "test", Name: "missing", Container: "api", Image: "example/api:v2",
	})
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("error=%v", err)
	}
	var statusError *apierrors.StatusError
	if !errors.As(err, &statusError) {
		t.Fatalf("status error was lost: %T %v", err, err)
	}
}

func TestWaitDeploymentRolloutObservesTargetGenerationAndAvailability(t *testing.T) {
	replicas := int32(2)
	pending := testDeployment("example/api:v2")
	pending.Generation = 3
	pending.Spec.Replicas = &replicas
	pending.Status = appsv1.DeploymentStatus{
		ObservedGeneration: 2, UpdatedReplicas: 1, AvailableReplicas: 1, UnavailableReplicas: 1,
	}
	ready := pending.DeepCopy()
	ready.Status = appsv1.DeploymentStatus{
		ObservedGeneration: 3, UpdatedReplicas: 2, ReadyReplicas: 2, AvailableReplicas: 2,
	}
	adapter := &rolloutSequenceAdapter{items: []*appsv1.Deployment{pending, ready}}
	runner := &Runner{
		adapter: adapter, timeout: time.Second, pollInterval: time.Millisecond, environment: "test",
	}

	result, err := runner.WaitDeploymentRollout(context.Background(), WaitRolloutInput{
		Namespace: "test", Name: "api", Generation: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if adapter.gets != 2 || result.ObservedGeneration != 3 || result.AvailableReplicas != 2 || result.UnavailableReplicas != 0 {
		t.Fatalf("gets=%d result=%#v", adapter.gets, result)
	}
}

func TestWaitDeploymentRolloutStopsOnContextDeadline(t *testing.T) {
	pending := testDeployment("example/api:v2")
	pending.Status = appsv1.DeploymentStatus{ObservedGeneration: 1}
	adapter := &rolloutSequenceAdapter{items: []*appsv1.Deployment{pending}}
	runner := &Runner{
		adapter: adapter, timeout: time.Second, pollInterval: time.Millisecond, environment: "test",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
	defer cancel()
	_, err := runner.WaitDeploymentRollout(ctx, WaitRolloutInput{
		Namespace: "test", Name: "api", Generation: 2,
	})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("error=%v", err)
	}
}

func TestListDeploymentsMapsDeadline(t *testing.T) {
	adapter := &blockingAdapter{}
	runner := &Runner{adapter: adapter, timeout: 5 * time.Millisecond, environment: "test"}
	_, err := runner.ListDeployments(context.Background(), ListDeploymentsInput{Namespace: "test"})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("error=%v", err)
	}
}

func TestDisabledRunnerReturnsUnavailable(t *testing.T) {
	runner, err := New("disabled", "", "test")
	if err != nil {
		t.Fatal(err)
	}
	_, err = runner.ListDeployments(context.Background(), ListDeploymentsInput{Namespace: "test"})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("error=%v", err)
	}
}

func TestNewRequiresKubeconfigPath(t *testing.T) {
	_, err := New("kubeconfig", "", "test")
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("error=%v", err)
	}
}

type blockingAdapter struct{}

func (*blockingAdapter) ListDeployments(ctx context.Context, _ string, _ metav1.ListOptions) (*appsv1.DeploymentList, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
func (*blockingAdapter) GetDeployment(context.Context, string, string) (*appsv1.Deployment, error) {
	return nil, errors.New("not implemented")
}
func (*blockingAdapter) UpdateDeployment(context.Context, string, *appsv1.Deployment) (*appsv1.Deployment, error) {
	return nil, errors.New("not implemented")
}

type rolloutSequenceAdapter struct {
	items []*appsv1.Deployment
	gets  int
}

func (*rolloutSequenceAdapter) ListDeployments(context.Context, string, metav1.ListOptions) (*appsv1.DeploymentList, error) {
	return nil, errors.New("not implemented")
}
func (a *rolloutSequenceAdapter) GetDeployment(context.Context, string, string) (*appsv1.Deployment, error) {
	index := a.gets
	if index >= len(a.items) {
		index = len(a.items) - 1
	}
	a.gets++
	return a.items[index].DeepCopy(), nil
}
func (*rolloutSequenceAdapter) UpdateDeployment(context.Context, string, *appsv1.Deployment) (*appsv1.Deployment, error) {
	return nil, errors.New("not implemented")
}

func testDeployment(image string) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name: "api", Namespace: "test", UID: types.UID("deploy-1"),
			Generation: 2, ResourceVersion: "7",
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "api"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "api"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: image}}},
			},
		},
	}
}
