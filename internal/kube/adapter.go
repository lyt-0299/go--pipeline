package kube

import (
	"context"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	appsv1client "k8s.io/client-go/kubernetes/typed/apps/v1"
)

// DeploymentAdapter keeps the Runner dependent on only the client-go calls it
// actually needs. Tests can replace this boundary without a real API Server.
type DeploymentAdapter interface {
	ListDeployments(context.Context, string, metav1.ListOptions) (*appsv1.DeploymentList, error)
	GetDeployment(context.Context, string, string) (*appsv1.Deployment, error)
	UpdateDeployment(context.Context, string, *appsv1.Deployment) (*appsv1.Deployment, error)
}

type ClientGoAdapter struct {
	apps appsv1client.AppsV1Interface
}

func NewClientGoAdapter(apps appsv1client.AppsV1Interface) *ClientGoAdapter {
	return &ClientGoAdapter{apps: apps}
}

func (a *ClientGoAdapter) ListDeployments(
	ctx context.Context,
	namespace string,
	options metav1.ListOptions,
) (*appsv1.DeploymentList, error) {
	return a.apps.Deployments(namespace).List(ctx, options)
}

func (a *ClientGoAdapter) GetDeployment(
	ctx context.Context,
	namespace string,
	name string,
) (*appsv1.Deployment, error) {
	return a.apps.Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
}

func (a *ClientGoAdapter) UpdateDeployment(
	ctx context.Context,
	namespace string,
	deployment *appsv1.Deployment,
) (*appsv1.Deployment, error) {
	return a.apps.Deployments(namespace).Update(ctx, deployment, metav1.UpdateOptions{})
}

var _ DeploymentAdapter = (*ClientGoAdapter)(nil)
