package kube

import (
	"context"
	"errors"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func TestListDeploymentsReturnsStableSummary(t *testing.T) {
	replicas := int32(3)
	client := fake.NewSimpleClientset(&appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name: "api", Namespace: "test", Generation: 4, Labels: map[string]string{"app": "api"},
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
	service := NewWithApps(client.AppsV1())

	items, err := service.ListDeployments(context.Background(), "test", "app=api")
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 || items[0].DesiredReplicas != 3 || items[0].ReadyReplicas != 2 || items[0].Images[0] != "example/api:v2" {
		t.Fatalf("items=%#v", items)
	}
}

func TestListDeploymentsRejectsInvalidNamespaceBeforeCallingAPI(t *testing.T) {
	client := fake.NewSimpleClientset()
	service := NewWithApps(client.AppsV1())
	if _, err := service.ListDeployments(context.Background(), "Bad_Namespace", ""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("error=%v", err)
	}
	if len(client.Actions()) != 0 {
		t.Fatalf("unexpected actions=%#v", client.Actions())
	}
}

func TestListDeploymentsMapsAPIFailure(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.Fake.PrependReactor("list", "deployments", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver unavailable")
	})
	service := NewWithApps(client.AppsV1())
	if _, err := service.ListDeployments(context.Background(), "test", ""); !errors.Is(err, ErrDependency) {
		t.Fatalf("error=%v", err)
	}
}

func TestDisabledServiceReturnsUnavailable(t *testing.T) {
	service, err := New("disabled", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.ListDeployments(context.Background(), "test", ""); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("error=%v", err)
	}
}
