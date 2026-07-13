package kube

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/kubernetes"
	appsv1client "k8s.io/client-go/kubernetes/typed/apps/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

var (
	ErrInvalidArgument = errors.New("invalid kubernetes argument")
	ErrUnavailable     = errors.New("kubernetes integration is disabled")
	ErrDependency      = errors.New("kubernetes api request failed")
)

type DeploymentSummary struct {
	Namespace         string   `json:"namespace"`
	Name              string   `json:"name"`
	DesiredReplicas   int32    `json:"desired_replicas"`
	ReadyReplicas     int32    `json:"ready_replicas"`
	UpdatedReplicas   int32    `json:"updated_replicas"`
	AvailableReplicas int32    `json:"available_replicas"`
	Images            []string `json:"images"`
	Generation        int64    `json:"generation"`
}

type Service struct {
	apps    appsv1client.AppsV1Interface
	timeout time.Duration
}

func New(mode, kubeconfigPath string) (*Service, error) {
	if mode == "disabled" || mode == "" {
		return &Service{timeout: 5 * time.Second}, nil
	}
	var cfg *rest.Config
	var err error
	switch mode {
	case "kubeconfig":
		// BuildConfigFromFlags 使用与 kubectl 相同的 kubeconfig 结构读取集群、用户和 Context。
		cfg, err = clientcmd.BuildConfigFromFlags("", kubeconfigPath)
	case "incluster":
		// InClusterConfig 从 Pod 挂载的 ServiceAccount Token 和 CA 构造访问配置。
		cfg, err = rest.InClusterConfig()
	default:
		return nil, fmt.Errorf("%w: unsupported mode %q", ErrInvalidArgument, mode)
	}
	if err != nil {
		return nil, fmt.Errorf("build kubernetes config: %w", err)
	}
	cfg.Timeout = 5 * time.Second
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("create kubernetes client: %w", err)
	}
	return NewWithApps(clientset.AppsV1()), nil
}

func NewWithApps(apps appsv1client.AppsV1Interface) *Service {
	return &Service{apps: apps, timeout: 5 * time.Second}
}

func (s *Service) ListDeployments(ctx context.Context, namespace, selector string) ([]DeploymentSummary, error) {
	namespace = strings.TrimSpace(namespace)
	selector = strings.TrimSpace(selector)
	if problems := validation.IsDNS1123Label(namespace); len(problems) > 0 {
		return nil, fmt.Errorf("%w: invalid namespace: %s", ErrInvalidArgument, strings.Join(problems, "; "))
	}
	if selector != "" {
		if _, err := labels.Parse(selector); err != nil {
			return nil, fmt.Errorf("%w: invalid label selector", ErrInvalidArgument)
		}
	}
	if s.apps == nil {
		return nil, ErrUnavailable
	}
	requestCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	items, err := s.apps.Deployments(namespace).List(requestCtx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("%w: list deployments", ErrDependency)
	}
	result := make([]DeploymentSummary, 0, len(items.Items))
	for _, deployment := range items.Items {
		images := make([]string, 0, len(deployment.Spec.Template.Spec.Containers))
		for _, container := range deployment.Spec.Template.Spec.Containers {
			images = append(images, container.Image)
		}
		sort.Strings(images)
		desired := int32(1)
		if deployment.Spec.Replicas != nil {
			desired = *deployment.Spec.Replicas
		}
		result = append(result, DeploymentSummary{
			Namespace: deployment.Namespace, Name: deployment.Name,
			DesiredReplicas: desired, ReadyReplicas: deployment.Status.ReadyReplicas,
			UpdatedReplicas:   deployment.Status.UpdatedReplicas,
			AvailableReplicas: deployment.Status.AvailableReplicas,
			Images:            images, Generation: deployment.Generation,
		})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, nil
}
